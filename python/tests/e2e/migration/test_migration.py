r"""End-to-end tests for the migration library via MigrationRunner.

All tests go through MigrationRunner (the top-level entry point), mirroring
real-world usage. Direct use of AssetMigrator/DatasetMigrator belongs in unit tests.

Tests cover:
  - Full migration of an asset with datasets, events, a run, a checklist, a video, and a workbook
  - Dataset file upload and channel verification
  - Standalone workbook template migration
  - Standalone dataset migration (a dataset not attached to any asset)
  - The `nom migrate copy` command, run from a config with `add_labels`, `standalone_dataset_rids`, and
    `standalone_video_rids`
  - Idempotency: running the same runner twice produces no duplicates
  - Resumption from a partial state: missing resources are created, existing ones reused
  - Resumption from a complete state: a fully-recorded state causes the runner to do nothing

Run with:
    uv run pytest python/tests/e2e/migration/ \
        --source-profile=<prod> --dest-profile=<staging> -v

Run the dataset-owner impersonation check with:
    uv run pytest python/tests/e2e/migration/test_migration.py \
        -k dataset_owner_with_impersonation \
        --source-profile=<source> --dest-profile=<destination> \
        --impersonation-dest-user-rid=<destination-user-rid> \
        --fail-on-skip -v
"""

from __future__ import annotations

from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Callable, Sequence
from unittest.mock import patch
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner
from nominal_api import scout_notebook_api

from nominal.core import NominalClient
from nominal.core._event_types import EventType
from nominal.core.asset import Asset
from nominal.core.checklist import Checklist
from nominal.core.data_review import DataReview
from nominal.core.dataset import Dataset
from nominal.core.event import Event
from nominal.core.filetype import FileTypes
from nominal.core.retention import KeepUntilExpiry
from nominal.core.run import Run
from nominal.core.video import Video
from nominal.core.workbook import Workbook
from nominal.exceptions import NominalFailedPreconditionError, NominalPermissionDeniedError
from nominal.experimental.dataset_utils import get_dataset_owner_rid
from nominal.experimental.migration.config.migration_data_config import AssetInclusionConfig, MigrationDatasetConfig
from nominal.experimental.migration.config.migration_resources import AssetResources, MigrationResources
from nominal.experimental.migration.migration_cli import (
    ImpersonationConfig,
    build_destination_client_resolver,
    migrate_cmd,
)
from nominal.experimental.migration.migration_runner import MigrationRunner
from nominal.experimental.migration.migration_state import MigrationState
from nominal.experimental.migration.resource_type import ResourceType
from nominal.protos.checklists.v1 import checklists_pb2
from nominal.protos.types import common_pb2
from tests.e2e import POLL_INTERVAL

RegisterCleanup = Callable[[Callable[[], None]], None]

# Includes the source resources' own label, so the migration must not add it a second time.
ADDED_LABELS = ("migration-e2e", "migration-e2e-added")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_resources(*assets: Asset) -> MigrationResources:
    """Wrap one or more source assets into a MigrationResources with no standalone templates."""
    return MigrationResources(
        source_assets={a.rid: AssetResources(asset=a, source_workbook_templates=[]) for a in assets},
        source_standalone_templates=[],
    )


def _no_files_config() -> MigrationDatasetConfig:
    return MigrationDatasetConfig(preserve_dataset_uuid=False, include_dataset_files=False)


def _with_files_config() -> MigrationDatasetConfig:
    return MigrationDatasetConfig(preserve_dataset_uuid=False, include_dataset_files=True)


def _make_runner(
    resources: MigrationResources,
    config: MigrationDatasetConfig,
    dest_client: NominalClient,
    state_path: Path,
    asset_inclusion_config: AssetInclusionConfig | None = None,
    added_labels: Sequence[str] = (),
) -> MigrationRunner:
    return MigrationRunner(
        migration_resources=resources,
        dataset_config=config,
        destination_client=dest_client,
        asset_inclusion_config=asset_inclusion_config,
        migration_state_path=state_path,
        added_labels=added_labels,
    )


def _dest_asset(runner: MigrationRunner, source_asset: Asset, dest_client: NominalClient) -> Asset:
    rid = runner.migration_state.get_mapped_rid(ResourceType.ASSET, source_asset.rid)
    assert rid is not None, f"No dest asset RID in migration state for source {source_asset.rid}"
    return dest_client.get_asset(rid)


def _create_source_asset(source_client: NominalClient, register_cleanup: RegisterCleanup) -> Asset:
    asset = source_client.create_asset(
        f"migration-e2e-asset-{uuid4()}",
        description="asset description",
        properties={"asset-prop": "asset-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(asset.archive)
    return asset


def _create_source_dataset(
    source_client: NominalClient, register_cleanup: RegisterCleanup, source_asset: Asset
) -> Dataset:
    ds = source_client.create_dataset(
        f"migration-e2e-ds-{uuid4()}",
        description="dataset description",
        properties={"ds-prop": "ds-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(ds.archive)
    source_asset.add_dataset("primary", ds, series_tags={"scope-tag": "scope-val"})
    return ds


def _create_source_standalone_dataset(source_client: NominalClient, register_cleanup: RegisterCleanup) -> Dataset:
    """A source dataset with metadata that no asset's data scope references."""
    ds = source_client.create_dataset(
        f"migration-e2e-standalone-ds-{uuid4()}",
        description="standalone dataset description",
        properties={"ds-prop": "ds-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(ds.archive)
    return ds


def _create_source_events(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    source_asset: Asset,
    start: datetime,
) -> tuple[Event, Event]:
    event_a = source_client.create_event(
        f"migration-e2e-event-a-{uuid4()}",
        EventType.FLAG,
        start,
        duration=timedelta(minutes=5),
        assets=[source_asset],
        description="event a description",
        properties={"event-prop": "flag"},
        labels=["migration-e2e"],
    )
    register_cleanup(event_a.archive)
    event_b = source_client.create_event(
        f"migration-e2e-event-b-{uuid4()}",
        EventType.INFO,
        start,
        duration=timedelta(minutes=10),
        assets=[source_asset],
        description="event b description",
        properties={"event-prop": "info"},
        labels=["migration-e2e"],
    )
    register_cleanup(event_b.archive)
    return event_a, event_b


def _create_source_attachment(source_client: NominalClient, register_cleanup: RegisterCleanup):  # type: ignore[return]
    att = source_client.create_attachment_from_io(
        BytesIO(b"migration-e2e-attachment-data"),
        f"migration-e2e-attachment-{uuid4()}.bin",
        FileTypes.BINARY,
        description="attachment description",
        properties={"att-prop": "att-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(att.archive)
    return att


def _create_source_run(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    source_asset: Asset,
    start: datetime,
    end: datetime,
    attachments: list | None = None,
) -> Run:
    kwargs = {}
    if attachments:
        kwargs["attachments"] = attachments
    run = source_client.create_run(
        f"migration-e2e-run-{uuid4()}",
        start,
        end,
        assets=[source_asset],
        description="run description",
        properties={"run-prop": "run-val"},
        labels=["migration-e2e"],
        **kwargs,
    )
    register_cleanup(run.archive)
    return run


def _create_source_checklist(client: NominalClient, checks: Sequence[checklists_pb2.CheckInput] = ()) -> Checklist:
    request = checklists_pb2.CreateChecklistRequest(
        checklist_metadata=checklists_pb2.ChecklistMetadata(
            title=f"migration-e2e-checklist-{uuid4()}",
            description="source checklist description",
            assignee_rid=client.get_user().rid,
            labels=["migration-e2e"],
            properties={"checklist-prop": "checklist-val"},
            is_published=True,
        ),
        checks=checks,
        workspace_rid=client.get_workspace().rid,
    )
    return Checklist._from_proto(client._clients, client._clients.checklist.CreateChecklist(request).checklist)


def _create_source_checklist_and_review(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    source_run: Run,
) -> tuple[Checklist, DataReview]:
    checklist = _create_source_checklist(source_client)
    register_cleanup(checklist.archive)
    data_review = checklist.execute(source_run)
    register_cleanup(data_review.archive)
    return checklist, data_review


def _create_source_video(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    source_asset: Asset | None,
    mp4_data: bytes,
    start: datetime,
) -> Video:
    """Create an ingested source video, added to `source_asset` under the "camera" scope unless it is None."""
    video = source_client.create_video(
        f"migration-e2e-video-{uuid4()}",
        description="video description",
        properties={"video-prop": "video-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(video.archive)
    video.add_from_io(BytesIO(mp4_data), "test.mp4", start=start).poll_until_ingestion_completed(interval=POLL_INTERVAL)
    if source_asset is not None:
        source_asset.add_video("camera", video)
    return video


def _create_source_workbook(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    source_asset: Asset,
) -> Workbook:
    """Create a workbook on the source asset.

    Creates an ephemeral template to instantiate the workbook, then archives the template
    immediately since it is only needed for setup.
    """
    template = source_client.create_workbook_template(
        f"migration-e2e-wb-template-{uuid4()}",
        description="workbook template description",
        labels=["migration-e2e"],
        properties={"wbt-prop": "wbt-val"},
    )
    workbook = template.create_workbook(asset=source_asset, title=f"migration-e2e-workbook-{uuid4()}")
    register_cleanup(workbook.archive)
    workbook.update(labels=["migration-e2e"], properties={"wb-prop": "wb-val"})
    template.archive()
    return workbook


def _create_multi_run_workbook(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    run_a: Run,
    run_b: Run,
) -> Workbook:
    """Create a workbook scoped to two runs via the raw notebook API.

    Uses a temporary single-run workbook to obtain a valid content structure, then creates
    a new workbook with both runs in the data scope.  The temp workbook and its template are
    archived immediately after reading their content.
    """
    clients = source_client._clients
    template = source_client.create_workbook_template(f"migration-e2e-tmp-template-{uuid4()}")
    tmp_wb = template.create_workbook(run=run_a, title=f"tmp-{uuid4()}")
    raw = clients.notebook.get(clients.auth_header, tmp_wb.rid)
    request = scout_notebook_api.CreateNotebookRequest(
        title=f"migration-e2e-multi-run-wb-{uuid4()}",
        description="",
        is_draft=False,
        state_as_json="{}",
        data_scope=scout_notebook_api.NotebookDataScope(
            asset_rids=None,
            run_rids=[run_a.rid, run_b.rid],
        ),
        layout=raw.layout,
        content_v2=raw.content_v2,
        event_refs=[],
        labels=["migration-e2e"],
        properties={"wb-prop": "wb-val"},
        workspace=clients.resolve_default_workspace_rid(),
    )
    raw_multi = clients.notebook.create(clients.auth_header, request)
    multi_wb = Workbook._from_conjure(clients, raw_multi)
    register_cleanup(multi_wb.archive)
    tmp_wb.archive()
    template.archive()
    return multi_wb


def _create_multi_asset_workbook(
    source_client: NominalClient,
    register_cleanup: RegisterCleanup,
    asset_a: Asset,
    asset_b: Asset,
) -> Workbook:
    """Create a workbook scoped to two assets via the raw notebook API.

    Uses a temporary single-asset workbook to obtain a valid content structure, then creates
    a new workbook with both assets in the data scope.  The temp workbook and its template are
    archived immediately after reading their content.
    """
    clients = source_client._clients
    template = source_client.create_workbook_template(f"migration-e2e-tmp-template-{uuid4()}")
    tmp_wb = template.create_workbook(asset=asset_a, title=f"tmp-{uuid4()}")
    raw = clients.notebook.get(clients.auth_header, tmp_wb.rid)
    request = scout_notebook_api.CreateNotebookRequest(
        title=f"migration-e2e-multi-asset-wb-{uuid4()}",
        description="",
        is_draft=False,
        state_as_json="{}",
        data_scope=scout_notebook_api.NotebookDataScope(
            asset_rids=[asset_a.rid, asset_b.rid],
            run_rids=None,
        ),
        layout=raw.layout,
        content_v2=raw.content_v2,
        event_refs=[],
        labels=["migration-e2e"],
        properties={"wb-prop": "wb-val"},
        workspace=clients.resolve_default_workspace_rid(),
    )
    raw_multi = clients.notebook.create(clients.auth_header, request)
    multi_wb = Workbook._from_conjure(clients, raw_multi)
    register_cleanup(multi_wb.archive)
    tmp_wb.archive()
    template.archive()
    return multi_wb


# ---------------------------------------------------------------------------
# Per-resource assertion helpers
# ---------------------------------------------------------------------------


def _assert_asset_migrated(source: Asset, dest: Asset, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties


def _assert_dataset_migrated(
    source: Dataset,
    dest: Dataset,
    scope_name: str,
    dest_asset: Asset,
    added_labels: Sequence[str] = (),
) -> None:
    _assert_dataset_metadata_migrated(source, dest, added_labels)
    # Linkage: dataset is accessible under the expected scope on the destination asset.
    dest_datasets = dict(dest_asset.list_datasets())
    assert scope_name in dest_datasets
    assert dest_datasets[scope_name].rid == dest.rid


def _assert_dataset_metadata_migrated(source: Dataset, dest: Dataset, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties


def _assert_event_migrated(source: Event, dest: Event, dest_asset: Asset, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.type == source.type
    assert dest.start == source.start
    assert dest.duration == source.duration
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties
    # Linkage: event is associated with exactly the destination asset (no others).
    assert dest.rid in {e.rid for e in dest_asset.search_events()}
    assert set(dest.asset_rids) == {dest_asset.rid}


def _assert_run_migrated(source: Run, dest: Run, dest_asset: Asset, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties
    assert dest.start == source.start
    assert dest.end == source.end
    # Linkage: bidirectional — run appears on the destination asset and references exactly it.
    assert dest.rid in {r.rid for r in dest_asset.list_runs()}
    assert set(dest.assets) == {dest_asset.rid}


def _assert_checklist_migrated(source: Checklist, dest: Checklist, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties


def _assert_video_metadata_migrated(source: Video, dest: Video, added_labels: Sequence[str] = ()) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties
    # File: the migrated video has exactly one file, fully ingested.
    dest_files = list(dest.list_files())
    assert len(dest_files) == 1
    dest_files[0].poll_until_ingestion_completed(interval=POLL_INTERVAL)


def _assert_video_migrated(
    source: Video, dest: Video, scope_name: str, dest_asset: Asset, added_labels: Sequence[str] = ()
) -> None:
    _assert_video_metadata_migrated(source, dest, added_labels)
    # Linkage: video is accessible under the expected scope on the destination asset.
    dest_videos = dict(dest_asset.list_videos())
    assert scope_name in dest_videos
    assert dest_videos[scope_name].rid == dest.rid


def _assert_workbook_migrated(
    source: Workbook, dest: Workbook, dest_asset: Asset, added_labels: Sequence[str] = ()
) -> None:
    assert dest.title == source.title
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties
    # Linkage: workbook appears on the destination asset and references exactly it.
    assert dest.rid in {w.rid for w in dest_asset.search_workbooks(include_drafts=True)}
    assert dest.asset_rids is not None
    assert set(dest.asset_rids) == {dest_asset.rid}


def _assert_workbook_migrated_multi_run(
    source: Workbook, dest: Workbook, dest_runs: list[Run], added_labels: Sequence[str] = ()
) -> None:
    assert dest.title == source.title
    assert sorted(dest.labels) == sorted({*source.labels, *added_labels})
    assert dest.properties == source.properties
    assert dest.run_rids is not None
    assert set(dest.run_rids) == {r.rid for r in dest_runs}


def _assert_workbook_migrated_multi_asset(source: Workbook, dest: Workbook, dest_assets: list[Asset]) -> None:
    assert dest.title == source.title
    assert set(dest.labels) == set(source.labels)
    assert dest.properties == source.properties
    assert dest.asset_rids is not None
    assert set(dest.asset_rids) == {a.rid for a in dest_assets}


def _assert_run_migrated_multi_asset(source: Run, dest: Run, dest_assets: list[Asset]) -> None:
    assert dest.name == source.name
    assert dest.description == source.description
    assert set(dest.labels) == set(source.labels)
    assert dest.properties == source.properties
    assert dest.start == source.start
    assert dest.end == source.end
    assert set(dest.assets) == {a.rid for a in dest_assets}


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_migrate_asset_maximal(  # noqa: PLR0915
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    mp4_data: bytes,
    tmp_path: Path,
):
    """Full (maximal) migration of an asset covering all resource types.

    Resource types covered: dataset, events, run, checklist, video, workbook, and attachment.

    Verifies:
    - All child resources exist on the destination with RID mappings in state
    - Metadata (name, description, labels, properties) is preserved for each resource
    - Every migrated resource carries the runner's added labels alongside its source labels
    - Resources are correctly linked to the migrated destination asset
    - Workbooks not in source_workbook_rids are excluded from migration
    """
    # --- source setup ---
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)
    source_asset = _create_source_asset(source_client, register_cleanup)
    source_ds = _create_source_dataset(source_client, register_cleanup, source_asset)
    event_a, event_b = _create_source_events(source_client, register_cleanup, source_asset, start)
    source_att = _create_source_attachment(source_client, register_cleanup)
    source_run = _create_source_run(source_client, register_cleanup, source_asset, start, end, attachments=[source_att])
    source_checklist, source_data_review = _create_source_checklist_and_review(
        source_client, register_cleanup, source_run
    )
    source_video = _create_source_video(source_client, register_cleanup, source_asset, mp4_data, start)
    source_workbook = _create_source_workbook(source_client, register_cleanup, source_asset)
    source_run_b = _create_source_run(source_client, register_cleanup, source_asset, start, end)
    source_multi_run_wb = _create_multi_run_workbook(source_client, register_cleanup, source_run, source_run_b)
    wb_excluded = _create_source_workbook(source_client, register_cleanup, source_asset)

    # --- migrate ---
    # source_workbook_rids restricts migration to the two intended workbooks; wb_excluded is omitted.
    resources = MigrationResources(
        source_assets={
            source_asset.rid: AssetResources(
                asset=source_asset,
                source_workbook_templates=[],
                source_workbook_rids=frozenset([source_workbook.rid, source_multi_run_wb.rid]),
            )
        },
        source_standalone_templates=[],
    )
    runner = _make_runner(
        resources, _no_files_config(), dest_client, tmp_path / "state.json", added_labels=ADDED_LABELS
    )
    runner.run_migration()
    state = runner.migration_state

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)

    # --- asset ---
    _assert_asset_migrated(source_asset, dest_asset, added_labels=ADDED_LABELS)

    # --- dataset ---
    dest_ds_rid = state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    assert dest_ds_rid is not None
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)
    _assert_dataset_migrated(source_ds, dest_ds, "primary", dest_asset, added_labels=ADDED_LABELS)
    # Verify series_tags are preserved: get_or_create_dataset raises on tag mismatch.
    matched = dest_asset.get_or_create_dataset("primary", series_tags={"scope-tag": "scope-val"})
    assert matched.rid == dest_ds.rid

    # --- events ---
    assert (dest_event_a_rid := state.get_mapped_rid(ResourceType.EVENT, event_a.rid)) is not None
    assert (dest_event_b_rid := state.get_mapped_rid(ResourceType.EVENT, event_b.rid)) is not None
    dest_event_a = dest_client.get_event(dest_event_a_rid)
    dest_event_b = dest_client.get_event(dest_event_b_rid)
    _assert_event_migrated(event_a, dest_event_a, dest_asset, added_labels=ADDED_LABELS)
    _assert_event_migrated(event_b, dest_event_b, dest_asset, added_labels=ADDED_LABELS)

    # --- run ---
    dest_run_rid = state.get_mapped_rid(ResourceType.RUN, source_run.rid)
    assert dest_run_rid is not None
    dest_run = dest_client.get_run(dest_run_rid)
    register_cleanup(dest_run.archive)
    _assert_run_migrated(source_run, dest_run, dest_asset, added_labels=ADDED_LABELS)

    # --- checklist + data review ---
    dest_checklist_rid = state.get_mapped_rid(ResourceType.CHECKLIST, source_checklist.rid)
    assert dest_checklist_rid is not None
    dest_checklist = dest_client.get_checklist(dest_checklist_rid)
    register_cleanup(dest_checklist.archive)
    _assert_checklist_migrated(source_checklist, dest_checklist, added_labels=ADDED_LABELS)
    assert state.get_mapped_rid(ResourceType.DATA_REVIEW, source_data_review.rid) is not None

    # --- video ---
    dest_video_rid = state.get_mapped_rid(ResourceType.VIDEO, source_video.rid)
    assert dest_video_rid is not None
    dest_video = dest_client.get_video(dest_video_rid)
    register_cleanup(dest_video.archive)
    _assert_video_migrated(source_video, dest_video, "camera", dest_asset, added_labels=ADDED_LABELS)

    # --- workbook ---
    dest_workbook_rid = state.get_mapped_rid(ResourceType.WORKBOOK, source_workbook.rid)
    assert dest_workbook_rid is not None
    dest_workbook = dest_client.get_workbook(dest_workbook_rid)
    register_cleanup(dest_workbook.archive)
    _assert_workbook_migrated(source_workbook, dest_workbook, dest_asset, added_labels=ADDED_LABELS)

    # --- run attachment ---
    dest_att_rid = state.get_mapped_rid(ResourceType.ATTACHMENT, source_att.rid)
    assert dest_att_rid is not None
    dest_att = dest_client.get_attachment(dest_att_rid)
    register_cleanup(dest_att.archive)
    assert dest_att.name == source_att.name
    assert sorted(dest_att.labels) == sorted({*source_att.labels, *ADDED_LABELS})

    # --- second run ---
    dest_run_b_rid = state.get_mapped_rid(ResourceType.RUN, source_run_b.rid)
    assert dest_run_b_rid is not None
    dest_run_b = dest_client.get_run(dest_run_b_rid)
    register_cleanup(dest_run_b.archive)
    _assert_run_migrated(source_run_b, dest_run_b, dest_asset, added_labels=ADDED_LABELS)

    # --- multi-run workbook ---
    dest_multi_run_wb_rid = state.get_mapped_rid(ResourceType.WORKBOOK, source_multi_run_wb.rid)
    assert dest_multi_run_wb_rid is not None
    dest_multi_run_wb = dest_client.get_workbook(dest_multi_run_wb_rid)
    register_cleanup(dest_multi_run_wb.archive)
    _assert_workbook_migrated_multi_run(
        source_multi_run_wb, dest_multi_run_wb, [dest_run, dest_run_b], added_labels=ADDED_LABELS
    )

    # --- workbook allowlist: excluded workbook is absent from migration state ---
    assert state.get_mapped_rid(ResourceType.WORKBOOK, wb_excluded.rid) is None


def test_migrate_asset_minimal(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Minimal migration: only the asset and its datasets are copied; all other resource types are excluded.

    Sets every AssetInclusionConfig flag to False and verifies that events, runs, and workbooks
    are absent from the migration state while the asset and dataset are still migrated.
    """
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)
    source_asset = _create_source_asset(source_client, register_cleanup)
    source_ds = _create_source_dataset(source_client, register_cleanup, source_asset)
    event_a, _ = _create_source_events(source_client, register_cleanup, source_asset, start)
    source_run = _create_source_run(source_client, register_cleanup, source_asset, start, end)
    source_workbook = _create_source_workbook(source_client, register_cleanup, source_asset)

    runner = _make_runner(
        _make_resources(source_asset),
        _no_files_config(),
        dest_client,
        tmp_path / "state.json",
        asset_inclusion_config=AssetInclusionConfig(
            include_video=False,
            include_runs=False,
            include_events=False,
            include_attachments=False,
            include_checklists=False,
            include_workbooks=False,
        ),
    )
    runner.run_migration()
    state = runner.migration_state

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)

    # Asset is always migrated.
    _assert_asset_migrated(source_asset, dest_asset)

    # Dataset is always migrated (controlled by dataset_config, not inclusion flags).
    dest_ds_rid = state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    assert dest_ds_rid is not None
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)
    _assert_dataset_migrated(source_ds, dest_ds, "primary", dest_asset)

    # All excluded resource types must be absent from the migration state.
    assert state.get_mapped_rid(ResourceType.EVENT, event_a.rid) is None
    assert state.get_mapped_rid(ResourceType.RUN, source_run.rid) is None
    assert state.get_mapped_rid(ResourceType.WORKBOOK, source_workbook.rid) is None


def test_migrate_asset_with_dataset_files(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    csv_data: bytes,
    tmp_path: Path,
):
    """Dataset files are copied and ingested on the destination when include_dataset_files=True."""
    source_asset = source_client.create_asset(f"migration-e2e-files-asset-{uuid4()}")
    register_cleanup(source_asset.archive)
    source_ds = source_client.create_dataset(f"migration-e2e-files-ds-{uuid4()}")
    register_cleanup(source_ds.archive)
    source_ds.add_from_io(BytesIO(csv_data), "timestamp", "iso_8601").poll_until_ingestion_completed(
        interval=POLL_INTERVAL
    )
    source_asset.add_dataset("primary", source_ds)

    runner = _make_runner(_make_resources(source_asset), _with_files_config(), dest_client, tmp_path / "state.json")
    runner.run_migration()

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)
    dest_ds_rid = runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    assert dest_ds_rid is not None
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)

    dest_files = list(dest_ds.list_files())
    assert len(dest_files) == 1
    dest_files[0].poll_until_ingestion_completed(interval=POLL_INTERVAL)

    source_channels = {ch.name for ch in source_ds.search_channels()}
    dest_channels = {ch.name for ch in dest_ds.search_channels()}
    assert source_channels.issubset(dest_channels), (
        f"Missing channels in destination dataset. Source channels: {source_channels}, Dest channels: {dest_channels}"
    )


@pytest.mark.parametrize("added_labels", [(), ADDED_LABELS], ids=["no-added-labels", "added-labels"])
def test_migrate_standalone_template(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
    added_labels: Sequence[str],
):
    """Standalone workbook templates are cloned to the destination client, with any added labels."""
    source_template = source_client.create_workbook_template(
        f"migration-e2e-standalone-template-{uuid4()}",
        description="standalone template description",
        labels=["migration-e2e"],
        properties={"wbt-prop": "wbt-val"},
    )
    register_cleanup(source_template.archive)

    resources = MigrationResources(
        source_assets={},
        source_standalone_templates=[source_template],
    )
    runner = _make_runner(
        resources, _no_files_config(), dest_client, tmp_path / "state.json", added_labels=added_labels
    )
    runner.run_migration()

    dest_template_rid = runner.migration_state.get_mapped_rid(ResourceType.WORKBOOK_TEMPLATE, source_template.rid)
    assert dest_template_rid is not None
    dest_template = dest_client.get_workbook_template(dest_template_rid)
    register_cleanup(dest_template.archive)
    assert dest_template.title == source_template.title
    assert dest_template.description == source_template.description
    assert sorted(dest_template.labels) == sorted({*source_template.labels, *added_labels})
    assert dest_template.properties == source_template.properties


@pytest.mark.parametrize("added_labels", [(), ADDED_LABELS], ids=["no-added-labels", "added-labels"])
def test_migrate_standalone_dataset(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
    added_labels: Sequence[str],
):
    """A standalone dataset is copied to the destination, with any added labels, without creating an asset."""
    source_ds = _create_source_standalone_dataset(source_client, register_cleanup)

    resources = MigrationResources(
        source_assets={},
        source_standalone_templates=[],
        source_standalone_datasets=[source_ds],
    )
    runner = _make_runner(
        resources, _no_files_config(), dest_client, tmp_path / "state.json", added_labels=added_labels
    )
    runner.run_migration()
    state = runner.migration_state

    dest_ds_rid = state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    assert dest_ds_rid is not None
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)
    _assert_dataset_metadata_migrated(source_ds, dest_ds, added_labels)
    assert ResourceType.ASSET.value not in state.rid_mapping
    assert ResourceType.ASSET_DATA_SCOPE.value not in state.rid_mapping


def test_migrate_copy_command_from_config(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    mp4_data: bytes,
    tmp_path: Path,
):
    """`nom migrate copy` migrates its config's assets, standalone datasets, and standalone videos,
    adding the config's add_labels.
    """
    source_asset = _create_source_asset(source_client, register_cleanup)
    source_ds = _create_source_dataset(source_client, register_cleanup, source_asset)
    source_standalone_ds = _create_source_standalone_dataset(source_client, register_cleanup)
    source_standalone_video = _create_source_video(
        source_client, register_cleanup, None, mp4_data, datetime(2024, 1, 1)
    )
    config_path = tmp_path / "migration.yml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "migration": {
                    "name": f"migration-e2e-copy-{uuid4()}",
                    "include_dataset_files": False,
                    "preserve_dataset_uuid": False,
                    "add_labels": list(ADDED_LABELS),
                    "source_asset_rids": [{"asset_rid": source_asset.rid}],
                    "standalone_dataset_rids": [source_standalone_ds.rid],
                    "standalone_video_rids": [source_standalone_video.rid],
                }
            }
        ),
        encoding="utf-8",
    )
    state_path = tmp_path / "state.json"
    args = [
        "copy",
        "--source-profile",
        "source",
        "--destination-profile",
        "destination",
        "--config",
        str(config_path),
        "--migration-state-path",
        str(state_path),
    ]

    # Hand the command the suite's clients instead of loading profiles, so it uses their temporary API keys.
    with patch.object(NominalClient, "from_profile", side_effect=[source_client, dest_client]):
        result = CliRunner().invoke(migrate_cmd, args, catch_exceptions=False)
    assert result.exit_code == 0, result.output

    state = MigrationState.from_json(state_path.read_text(encoding="utf-8"))
    assert (dest_asset_rid := state.get_mapped_rid(ResourceType.ASSET, source_asset.rid)) is not None
    assert (dest_ds_rid := state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)) is not None
    dest_asset = dest_client.get_asset(dest_asset_rid)
    register_cleanup(dest_asset.archive)
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)
    _assert_asset_migrated(source_asset, dest_asset, added_labels=ADDED_LABELS)
    _assert_dataset_migrated(source_ds, dest_ds, "primary", dest_asset, added_labels=ADDED_LABELS)
    assert (dest_standalone_ds_rid := state.get_mapped_rid(ResourceType.DATASET, source_standalone_ds.rid)) is not None
    dest_standalone_ds = dest_client.get_dataset(dest_standalone_ds_rid)
    register_cleanup(dest_standalone_ds.archive)
    _assert_dataset_metadata_migrated(source_standalone_ds, dest_standalone_ds, added_labels=ADDED_LABELS)
    dest_standalone_video_rid = state.get_mapped_rid(ResourceType.VIDEO, source_standalone_video.rid)
    assert dest_standalone_video_rid is not None
    dest_standalone_video = dest_client.get_video(dest_standalone_video_rid)
    register_cleanup(dest_standalone_video.archive)
    _assert_video_metadata_migrated(source_standalone_video, dest_standalone_video, added_labels=ADDED_LABELS)
    # The standalone video is copied on its own, so no destination asset scope points to it.
    assert dest_standalone_video_rid not in (video.rid for _scope, video in dest_asset.list_videos())


def test_migrate_standalone_checklist(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Standalone checklists are cloned to the destination client without any run or execution."""
    source_checklist = _create_source_checklist(
        source_client, checks=[checklists_pb2.CheckInput(title="Inspect seals", priority=common_pb2.P1)]
    )
    register_cleanup(source_checklist.archive)

    resources = MigrationResources(
        source_assets={},
        source_standalone_templates=[],
        source_standalone_checklists=[source_checklist],
    )
    runner = _make_runner(resources, _no_files_config(), dest_client, tmp_path / "state.json")
    runner.run_migration()

    dest_checklist_rid = runner.migration_state.get_mapped_rid(ResourceType.CHECKLIST, source_checklist.rid)
    assert dest_checklist_rid is not None
    dest_checklist = dest_client.get_checklist(dest_checklist_rid)
    register_cleanup(dest_checklist.archive)
    assert dest_checklist.name == source_checklist.name
    assert dest_checklist.description == source_checklist.description
    assert set(dest_checklist.labels) == set(source_checklist.labels)
    assert dest_checklist.properties == source_checklist.properties
    (original,) = source_checklist._get_latest_api().entries
    (copied,) = dest_checklist._get_latest_api().entries
    assert copied.check.title == "Inspect seals"
    assert original.check.check_lineage_rid
    assert not copied.check.HasField("condition")
    assert copied.check.check_lineage_rid.rsplit(".", 1)[-1] == original.check.check_lineage_rid.rsplit(".", 1)[-1]


def test_migration_idempotency(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Running run_migration() twice on the same runner creates no duplicate resources."""
    source_asset = source_client.create_asset(f"migration-e2e-idempotent-asset-{uuid4()}")
    register_cleanup(source_asset.archive)
    source_ds = source_client.create_dataset(f"migration-e2e-idempotent-ds-{uuid4()}")
    register_cleanup(source_ds.archive)
    source_asset.add_dataset("primary", source_ds)

    runner = _make_runner(_make_resources(source_asset), _no_files_config(), dest_client, tmp_path / "state.json")

    runner.run_migration()
    dest_asset_rid_1 = runner.migration_state.get_mapped_rid(ResourceType.ASSET, source_asset.rid)
    dest_ds_rid_1 = runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    assert dest_asset_rid_1 is not None
    assert dest_ds_rid_1 is not None
    register_cleanup(dest_client.get_asset(dest_asset_rid_1).archive)
    register_cleanup(dest_client.get_dataset(dest_ds_rid_1).archive)

    runner.run_migration()
    assert runner.migration_state.get_mapped_rid(ResourceType.ASSET, source_asset.rid) == dest_asset_rid_1
    assert runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds.rid) == dest_ds_rid_1


def test_resume_partial_migration(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Resuming from a partial state completes the migration without duplicating already-migrated resources.

    Simulates a crash mid-migration: ds1 was already created on the destination and recorded
    in the state file, but ds2 and the asset itself were not. The runner must create the asset
    and ds2 fresh, reuse the pre-existing ds1 (no duplicate), and link both to the new asset.
    """
    source_asset = source_client.create_asset(f"migration-e2e-partial-asset-{uuid4()}")
    register_cleanup(source_asset.archive)
    source_ds1 = source_client.create_dataset(f"migration-e2e-partial-ds1-{uuid4()}")
    register_cleanup(source_ds1.archive)
    source_ds2 = source_client.create_dataset(f"migration-e2e-partial-ds2-{uuid4()}")
    register_cleanup(source_ds2.archive)
    source_asset.add_dataset("primary", source_ds1)
    source_asset.add_dataset("secondary", source_ds2)

    # Simulate a previous run: ds1 already exists on dest, state file was written, then crash.
    pre_dest_ds1 = dest_client.create_dataset(f"migration-e2e-partial-ds1-pre-{uuid4()}")
    register_cleanup(pre_dest_ds1.archive)
    partial_state = MigrationState(rid_mapping={ResourceType.DATASET.value: {source_ds1.rid: pre_dest_ds1.rid}})
    state_file = tmp_path / "state.json"
    state_file.write_text(partial_state.to_json(), encoding="utf-8")

    runner = _make_runner(_make_resources(source_asset), _no_files_config(), dest_client, state_file)
    runner.run_migration()

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)
    dest_ds2_rid = runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds2.rid)
    assert dest_ds2_rid is not None
    register_cleanup(dest_client.get_dataset(dest_ds2_rid).archive)

    # ds1 was reused — no duplicate created.
    assert runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds1.rid) == pre_dest_ds1.rid

    # Both scopes are linked on the destination asset.
    dest_datasets = dict(dest_asset.list_datasets())
    assert "primary" in dest_datasets
    assert "secondary" in dest_datasets
    assert dest_datasets["primary"].rid == pre_dest_ds1.rid


def test_resume_complete_migration(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Resuming from a complete state file creates nothing new.

    Runs the full migration with one runner, then creates a second runner pointed at the
    same state file. The second run must return identical RIDs for every resource.
    """
    source_asset = source_client.create_asset(f"migration-e2e-complete-asset-{uuid4()}")
    register_cleanup(source_asset.archive)
    source_ds1 = source_client.create_dataset(f"migration-e2e-complete-ds1-{uuid4()}")
    register_cleanup(source_ds1.archive)
    source_ds2 = source_client.create_dataset(f"migration-e2e-complete-ds2-{uuid4()}")
    register_cleanup(source_ds2.archive)
    source_asset.add_dataset("primary", source_ds1)
    source_asset.add_dataset("secondary", source_ds2)

    resources = _make_resources(source_asset)
    config = _no_files_config()
    state_file = tmp_path / "state.json"

    # First run: full migration.
    first_runner = _make_runner(resources, config, dest_client, state_file)
    first_runner.run_migration()
    dest_asset_rid = first_runner.migration_state.get_mapped_rid(ResourceType.ASSET, source_asset.rid)
    dest_ds1_rid = first_runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds1.rid)
    dest_ds2_rid = first_runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds2.rid)
    assert dest_asset_rid and dest_ds1_rid and dest_ds2_rid
    register_cleanup(dest_client.get_asset(dest_asset_rid).archive)
    register_cleanup(dest_client.get_dataset(dest_ds1_rid).archive)
    register_cleanup(dest_client.get_dataset(dest_ds2_rid).archive)

    # Second run: loads the complete state file, should create nothing.
    # MigrationRunner increments the output path to state_v2.json but reuses the loaded state.
    second_runner = _make_runner(resources, config, dest_client, state_file)
    second_runner.run_migration()

    assert second_runner.migration_state.get_mapped_rid(ResourceType.ASSET, source_asset.rid) == dest_asset_rid
    assert second_runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds1.rid) == dest_ds1_rid
    assert second_runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_ds2.rid) == dest_ds2_rid

    dest_asset = dest_client.get_asset(dest_asset_rid)
    dest_datasets = dict(dest_asset.list_datasets())
    assert "primary" in dest_datasets
    assert "secondary" in dest_datasets
    assert dest_datasets["primary"].rid == dest_ds1_rid
    assert dest_datasets["secondary"].rid == dest_ds2_rid


def test_migrate_multi_asset_scenario(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Migration of a run linked to two assets and a workbook scoped to two assets.

    Verifies:
    - Multi-asset run: after migrating both assets, the destination run references both
      destination asset RIDs (the second asset is added via _ensure_assets_added on the
      second pass).
    - Multi-asset workbook: deferred migration produces a workbook with both destination
      asset RIDs in its data scope, and the pending queue is cleared.
    """
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)

    source_asset_a = _create_source_asset(source_client, register_cleanup)
    source_asset_b = _create_source_asset(source_client, register_cleanup)

    source_run = source_client.create_run(
        f"migration-e2e-multi-asset-run-{uuid4()}",
        start,
        end,
        assets=[source_asset_a, source_asset_b],
        description="multi-asset run description",
        properties={"run-prop": "run-val"},
        labels=["migration-e2e"],
    )
    register_cleanup(source_run.archive)

    source_multi_asset_wb = _create_multi_asset_workbook(
        source_client, register_cleanup, source_asset_a, source_asset_b
    )

    runner = _make_runner(
        _make_resources(source_asset_a, source_asset_b),
        _no_files_config(),
        dest_client,
        tmp_path / "state.json",
    )
    runner.run_migration()
    state = runner.migration_state

    dest_asset_a = _dest_asset(runner, source_asset_a, dest_client)
    dest_asset_b = _dest_asset(runner, source_asset_b, dest_client)
    register_cleanup(dest_asset_a.archive)
    register_cleanup(dest_asset_b.archive)

    # --- multi-asset run ---
    dest_run_rid = state.get_mapped_rid(ResourceType.RUN, source_run.rid)
    assert dest_run_rid is not None
    dest_run = dest_client.get_run(dest_run_rid)
    register_cleanup(dest_run.archive)
    _assert_run_migrated_multi_asset(source_run, dest_run, [dest_asset_a, dest_asset_b])

    # --- multi-asset workbook ---
    dest_wb_rid = state.get_mapped_rid(ResourceType.WORKBOOK, source_multi_asset_wb.rid)
    assert dest_wb_rid is not None
    dest_wb = dest_client.get_workbook(dest_wb_rid)
    register_cleanup(dest_wb.archive)
    _assert_workbook_migrated_multi_asset(source_multi_asset_wb, dest_wb, [dest_asset_a, dest_asset_b])
    assert source_multi_asset_wb.rid not in state.pending_multi_asset_workbooks


def test_multi_run_workbook_waits_for_run_migrated_later(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """A workbook spanning runs on two assets waits through a migration of one asset, then copies
    when a second migration with the same state file migrates the other.
    """
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)

    source_asset_a = _create_source_asset(source_client, register_cleanup)
    source_asset_b = _create_source_asset(source_client, register_cleanup)
    source_run_a = _create_source_run(source_client, register_cleanup, source_asset_a, start, end)
    source_run_b = _create_source_run(source_client, register_cleanup, source_asset_b, start, end)
    source_wb = _create_multi_run_workbook(source_client, register_cleanup, source_run_a, source_run_b)
    state_file = tmp_path / "state.json"

    first_runner = _make_runner(_make_resources(source_asset_a), _no_files_config(), dest_client, state_file)
    first_runner.run_migration()
    first_state = first_runner.migration_state
    register_cleanup(_dest_asset(first_runner, source_asset_a, dest_client).archive)

    assert first_state.get_mapped_rid(ResourceType.WORKBOOK, source_wb.rid) is None
    assert source_wb.rid in first_state.pending_multi_run_workbooks
    assert [(s.source_rid, s.reason) for s in first_state.skipped_resources] == [
        (source_wb.rid, f"waiting for runs not yet migrated: {[source_run_b.rid]}")
    ]

    second_runner = _make_runner(_make_resources(source_asset_b), _no_files_config(), dest_client, state_file)
    second_runner.run_migration()
    state = second_runner.migration_state
    register_cleanup(_dest_asset(second_runner, source_asset_b, dest_client).archive)

    dest_runs = []
    for source_run in (source_run_a, source_run_b):
        dest_run_rid = state.get_mapped_rid(ResourceType.RUN, source_run.rid)
        assert dest_run_rid is not None
        dest_runs.append(dest_client.get_run(dest_run_rid))
        register_cleanup(dest_runs[-1].archive)
    dest_wb_rid = state.get_mapped_rid(ResourceType.WORKBOOK, source_wb.rid)
    assert dest_wb_rid is not None
    dest_wb = dest_client.get_workbook(dest_wb_rid)
    register_cleanup(dest_wb.archive)
    _assert_workbook_migrated_multi_run(source_wb, dest_wb, dest_runs)
    assert state.pending_multi_run_workbooks == {}
    assert state.skipped_resources == []


def test_dry_run_creates_nothing(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Dry-run mode traverses all source resources but writes nothing to the destination.

    Verifies:
    - The state file is not written to disk.
    - Every in-memory RID mapping is a self-mapping (source_rid → source_rid), confirming
      that no real destination resources were created and that child resources were visited.
    """
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)

    source_asset = _create_source_asset(source_client, register_cleanup)
    source_ds = _create_source_dataset(source_client, register_cleanup, source_asset)
    source_run = _create_source_run(source_client, register_cleanup, source_asset, start, end)

    state_file = tmp_path / "dry_run_state.json"
    runner = MigrationRunner(
        migration_resources=_make_resources(source_asset),
        dataset_config=_no_files_config(),
        destination_client=dest_client,
        migration_state_path=state_file,
        dry_run=True,
    )
    runner.run_migration()
    state = runner.migration_state

    # State file must not be written in dry-run mode.
    assert not state_file.exists(), "Dry-run must not write a state file"

    # All in-memory mappings must be self-mappings (source → source placeholder).
    # This also confirms child resources were visited (otherwise they'd be absent from state).
    assert state.get_mapped_rid(ResourceType.ASSET, source_asset.rid) == source_asset.rid
    assert state.get_mapped_rid(ResourceType.DATASET, source_ds.rid) == source_ds.rid
    assert state.get_mapped_rid(ResourceType.RUN, source_run.rid) == source_run.rid

    # ASSET_DATA_SCOPE uses a composite key ("{asset_rid}:{scope_name}") → dataset_rid, not a
    # simple rid → rid mapping, so it must be checked separately.
    scope_key = f"{source_asset.rid}:primary"
    assert state.get_mapped_rid(ResourceType.ASSET_DATA_SCOPE, scope_key) == source_ds.rid

    for resource_type_str, mappings in state.rid_mapping.items():
        if resource_type_str == ResourceType.ASSET_DATA_SCOPE.value:
            continue
        for source_rid, mapped_rid in mappings.items():
            assert source_rid == mapped_rid, (
                f"Dry-run produced a real destination mapping for {resource_type_str}: {source_rid} → {mapped_rid}"
            )


def test_migrate_maps_checklist_assignee_without_impersonation(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
    pytestconfig,
):
    """The checklist assignee is translated through user_rid_mapping with no impersonation involved.

    The assignee is a plain request field — any caller may set it — so this covers the
    assignee-mapping feature end-to-end using only the service account's own privileges,
    unlike created_by attribution, which requires impersonation (org admin) rights.
    Requires --impersonation-dest-user-rid: a valid, active user on the destination.
    """
    dest_user_rid = pytestconfig.getoption("impersonation_dest_user_rid")
    if not dest_user_rid:
        pytest.skip("--impersonation-dest-user-rid required")
    source_user_rid = pytestconfig.getoption("impersonation_source_user_rid") or source_client.get_user().rid

    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)
    source_asset = _create_source_asset(source_client, register_cleanup)
    source_run = _create_source_run(source_client, register_cleanup, source_asset, start, end)
    # Created by the source user, so the source checklist's assignee defaults to source_user_rid.
    source_checklist, source_data_review = _create_source_checklist_and_review(
        source_client, register_cleanup, source_run
    )

    runner = MigrationRunner(
        migration_resources=_make_resources(source_asset),
        dataset_config=_no_files_config(),
        destination_client=dest_client,
        user_rid_mapping={source_user_rid: dest_user_rid},
        migration_state_path=tmp_path / "state.json",
    )
    runner.run_migration()
    state = runner.migration_state

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)
    dest_run_rid = state.get_mapped_rid(ResourceType.RUN, source_run.rid)
    assert dest_run_rid is not None
    register_cleanup(dest_client.get_run(dest_run_rid).archive)

    dest_checklist_rid = state.get_mapped_rid(ResourceType.CHECKLIST, source_checklist.rid)
    assert dest_checklist_rid is not None
    dest_checklist = dest_client.get_checklist(dest_checklist_rid)
    register_cleanup(dest_checklist.archive)
    assert dest_checklist._get_latest_api().metadata.assignee_rid == dest_user_rid

    dest_review_rid = state.get_mapped_rid(ResourceType.DATA_REVIEW, source_data_review.rid)
    assert dest_review_rid is not None
    dest_review = dest_client.get_data_review(dest_review_rid)
    register_cleanup(dest_review.archive)


def test_migrate_preserves_dataset_owner_with_impersonation(
    source_client: NominalClient,
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
    pytestconfig,
):
    """A migrated dataset is owned by the mapped destination user, not the migration caller.

    Requires --impersonation-dest-user-rid to name an active destination user and a
    destination profile whose caller may impersonate that user.
    """
    dest_user_rid = pytestconfig.getoption("impersonation_dest_user_rid")
    if not dest_user_rid:
        pytest.skip("--impersonation-dest-user-rid required")

    source_asset = _create_source_asset(source_client, register_cleanup)
    source_dataset = _create_source_dataset(source_client, register_cleanup, source_asset)
    actual_source_owner_rid = get_dataset_owner_rid(source_dataset)
    source_user_rid = pytestconfig.getoption("impersonation_source_user_rid") or actual_source_owner_rid
    assert actual_source_owner_rid == source_user_rid, (
        "--impersonation-source-user-rid must match the owner of the source dataset"
    )

    destination_client_resolver = build_destination_client_resolver(
        dest_client,
        ImpersonationConfig(
            enabled=True,
            source_to_destination_user_rids={source_user_rid: dest_user_rid},
        ),
    )
    assert destination_client_resolver is not None
    runner = MigrationRunner(
        migration_resources=_make_resources(source_asset),
        dataset_config=_no_files_config(),
        destination_client=dest_client,
        destination_client_resolver=destination_client_resolver,
        migration_state_path=tmp_path / "state.json",
    )
    runner.run_migration()

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)
    dest_dataset_rid = runner.migration_state.get_mapped_rid(ResourceType.DATASET, source_dataset.rid)
    assert dest_dataset_rid is not None
    dest_dataset = dest_client.get_dataset(dest_dataset_rid)
    register_cleanup(dest_dataset.archive)

    assert get_dataset_owner_rid(dest_dataset) == dest_user_rid


def _skip_unless_retention_allowed(client: NominalClient, register_cleanup: RegisterCleanup) -> None:
    """Skip the test unless the client may change retention, by trying it on a scratch dataset."""
    scratch = client.create_dataset(f"migration-e2e-retention-probe-{uuid4()}", labels=["migration-e2e"])
    register_cleanup(scratch.archive)
    try:
        scratch.upsert_retention_exemption("probe", datetime(2024, 1, 1), datetime(2024, 1, 2))
    except (NominalPermissionDeniedError, NominalFailedPreconditionError) as error:
        pytest.skip(f"The tenant does not allow retention changes: {error}")


def test_migrate_retention(
    dest_client: NominalClient,
    register_cleanup: RegisterCleanup,
    tmp_path: Path,
):
    """Retention policies, manual exemptions, and run locks are copied; a locked run's exemptions are not duplicated.

    Copies within the destination tenant rather than from the source tenant: setting retention needs organization
    admin access and dataset retention enabled, and the source tenant's CI user has neither. The copy goes through
    the same code as a cross-tenant one, since the migrator reads the source objects and writes with the destination
    client. The test is skipped when the tenant refuses retention changes.
    """
    _skip_unless_retention_allowed(dest_client, register_cleanup)
    start = datetime(2024, 1, 1)
    end = start + timedelta(hours=1)
    source_asset = _create_source_asset(dest_client, register_cleanup)
    source_ds = _create_source_dataset(dest_client, register_cleanup, source_asset)
    source_run = _create_source_run(dest_client, register_cleanup, source_asset, start, end)
    source_ds.set_retention_policy(KeepUntilExpiry(expiry_days=3650))
    source_ds.upsert_retention_exemption("migration-e2e-manual", start, end, description="manual exemption")
    source_run.lock()

    runner = _make_runner(
        _make_resources(source_asset),
        _no_files_config(),
        dest_client,
        tmp_path / "state.json",
        asset_inclusion_config=AssetInclusionConfig(
            include_video=False,
            include_events=False,
            include_attachments=False,
            include_checklists=False,
            include_workbooks=False,
            include_retention=True,
        ),
    )
    runner.run_migration()
    state = runner.migration_state

    dest_asset = _dest_asset(runner, source_asset, dest_client)
    register_cleanup(dest_asset.archive)
    dest_ds_rid = state.get_mapped_rid(ResourceType.DATASET, source_ds.rid)
    dest_run_rid = state.get_mapped_rid(ResourceType.RUN, source_run.rid)
    assert dest_ds_rid is not None and dest_run_rid is not None
    dest_ds = dest_client.get_dataset(dest_ds_rid)
    register_cleanup(dest_ds.archive)
    register_cleanup(dest_client.get_run(dest_run_rid).archive)

    assert dest_ds.retention_policy == KeepUntilExpiry(expiry_days=3650)
    assert dest_client.get_run(dest_run_rid).is_locked
    exemptions = {e.source_id: e for e in dest_ds.list_retention_exemptions(start, end)}
    # The manual exemption is copied; the source run's exemption is replaced by the destination run's own.
    assert set(exemptions) == {"migration-e2e-manual", dest_run_rid}
    assert exemptions["migration-e2e-manual"].description == "manual exemption"
