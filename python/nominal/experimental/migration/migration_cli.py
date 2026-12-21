from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Collection, Iterable, Literal, Sequence

import click
import yaml

from nominal.cli.util.global_decorators import client_options, global_options
from nominal.core import ArchiveStatusFilter, Asset, Checklist, Dataset, NominalClient, Video, Workbook, Workspace
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.experimental import as_user
from nominal.experimental.dataset_utils import get_dataset_owner_rid
from nominal.experimental.migration.channel_sync import ChannelSyncOptions, sync_missing_channel_data
from nominal.experimental.migration.config.migration_data_config import AssetInclusionConfig, MigrationDatasetConfig
from nominal.experimental.migration.config.migration_resources import AssetResources, MigrationResources
from nominal.experimental.migration.migration_decorators import migration_client_options
from nominal.experimental.migration.migration_runner import MigrationRunner
from nominal.experimental.migration.migration_summary import build_summary, load_migration_block
from nominal.experimental.migration.migrator.context import DestinationClientResolver
from nominal.experimental.migration.parallel_migration_runner import run_parallel_migration
from nominal.experimental.migration.resource_type import ResourceType
from nominal.experimental.migration.utils.video_file_utils import DEFAULT_INGEST_POLL_TIMEOUT
from nominal.protos.sandbox.v1 import sandbox_workspace_pb2

logger = logging.getLogger(__name__)

UnmappedSourceUserBehavior = Literal["service_user"]


@dataclass(frozen=True)
class ImpersonationConfig:
    enabled: bool
    source_to_destination_user_rids: dict[str, str]
    unmapped_source_user_behavior: UnmappedSourceUserBehavior = "service_user"


def _parse_asset_entry(
    source_client: NominalClient,
    entry: Any,
    index: int,
    *,
    asset_rid: str | None = None,
    path_label: str,
) -> AssetResources:
    if not isinstance(entry, dict):
        raise click.UsageError(f"'{path_label}' must be a mapping.")

    if asset_rid is None:
        rid = entry.get("asset_rid")
        if not isinstance(rid, str) or not rid.strip():
            raise click.UsageError(f"'{path_label}.asset_rid' must be a non-empty string.")
    else:
        rid = asset_rid
        if "asset_rid" in entry and entry.get("asset_rid") != rid:
            raise click.UsageError(f"'migration.source_assets' entry {index} asset_rid does not match map key '{rid}'.")

    asset_resource = source_client.get_asset(rid)
    if not asset_resource:
        raise click.UsageError(f"Asset with RID '{rid}' not found in source client.")

    template_rids = entry.get("workbook_template_rids")
    if template_rids is None:
        template_rids = []
    elif not isinstance(template_rids, list) or not all(isinstance(t, str) and t.strip() for t in template_rids):
        raise click.UsageError(f"'{path_label}.workbook_template_rids' must be a list of strings.")

    templates = []
    for t in template_rids:
        template_resource = source_client.get_workbook_template(t)
        if not template_resource:
            raise click.UsageError(f"Workbook Template with RID '{t}' not found in source client.")
        templates.append(template_resource)

    return AssetResources(asset=asset_resource, source_workbook_templates=templates)


def _require_non_empty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise click.UsageError(f"'{label}' must be a non-empty string.")
    return value


def _require_bool(value: Any, label: str) -> bool:
    if not isinstance(value, bool):
        raise click.UsageError(f"'{label}' must be a boolean.")
    return value


def _optional_bool(value: Any, label: str, default: bool) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):
        raise click.UsageError(f"'{label}' must be a boolean.")
    return value


def _load_asset_resources(
    source_client: NominalClient,
    asset_rids: Any,
    source_assets: Any,
) -> dict[str, AssetResources]:
    if asset_rids is not None and source_assets is not None:
        raise click.UsageError("Provide only one of 'migration.source_asset_rids' or 'migration.source_assets'.")

    if source_assets is None:
        # An absent or empty source_asset_rids means no assets to migrate; skip straight to
        # standalone_workbook_template_rids rather than failing.
        if asset_rids is None or asset_rids == []:
            return {}
        if not isinstance(asset_rids, list):
            raise click.UsageError("'migration.source_asset_rids' must be a list.")
        return _load_asset_resources_from_list(source_client, asset_rids)

    if not isinstance(source_assets, dict) or not source_assets:
        raise click.UsageError("'migration.source_assets' must be a non-empty mapping.")
    return _load_asset_resources_from_map(source_client, source_assets)


def _load_asset_resources_from_list(source_client: NominalClient, asset_rids: list[Any]) -> dict[str, AssetResources]:
    asset_resources_by_rid: dict[str, AssetResources] = {}
    for i, entry in enumerate(asset_rids):
        asset_resource = _parse_asset_entry(source_client, entry, i, path_label=f"migration.source_asset_rids[{i}]")
        rid = asset_resource.asset.rid
        if rid in asset_resources_by_rid:
            raise click.UsageError(f"Duplicate asset RID '{rid}' in migration.source_asset_rids.")
        asset_resources_by_rid[rid] = asset_resource
    return asset_resources_by_rid


def _load_asset_resources_from_map(
    source_client: NominalClient, source_assets: dict[Any, Any]
) -> dict[str, AssetResources]:
    asset_resources_by_rid: dict[str, AssetResources] = {}
    for rid, entry in source_assets.items():
        if not isinstance(rid, str) or not rid.strip():
            raise click.UsageError("'migration.source_assets' keys must be non-empty strings.")
        if not isinstance(entry, dict):
            raise click.UsageError(f"'migration.source_assets.{rid}' must be a mapping.")
        asset_resource = _parse_asset_entry(
            source_client,
            entry,
            0,
            asset_rid=rid,
            path_label=f"migration.source_assets.{rid}",
        )
        if rid in asset_resources_by_rid:
            raise click.UsageError(f"Duplicate asset RID '{rid}' in migration.source_assets.")
        asset_resources_by_rid[rid] = asset_resource
    return asset_resources_by_rid


def _load_standalone_templates(source_client: NominalClient, template_rids: Any) -> list[Any]:
    if template_rids is None:
        return []

    if not isinstance(template_rids, list) or not all(isinstance(t, str) and t.strip() for t in template_rids):
        raise click.UsageError("'migration.standalone_workbook_template_rids' must be a list of strings.")

    templates = []
    for t in template_rids:
        template_resource = source_client.get_workbook_template(t)
        if not template_resource:
            raise click.UsageError(f"Workbook Template with RID '{t}' not found in source client.")
        templates.append(template_resource)
    return templates


def _load_standalone_checklists(source_client: NominalClient, checklist_rids: Any) -> list[Checklist]:
    if checklist_rids is None:
        return []

    if not isinstance(checklist_rids, list) or not all(isinstance(c, str) and c.strip() for c in checklist_rids):
        raise click.UsageError("'migration.standalone_checklist_rids' must be a list of strings.")

    checklists = []
    for c in checklist_rids:
        try:
            checklist_resource = source_client.get_checklist(c)
        except Exception as exc:
            raise click.UsageError(f"Checklist with RID '{c}' not found in source client.") from exc
        checklists.append(checklist_resource)
    return checklists


def _load_standalone_datasets(source_client: NominalClient, dataset_rids: Any) -> list[Dataset]:
    if dataset_rids is None:
        return []

    if not isinstance(dataset_rids, list) or not all(isinstance(d, str) and d.strip() for d in dataset_rids):
        raise click.UsageError("'migration.standalone_dataset_rids' must be a list of strings.")

    datasets_by_rid = {dataset.rid: dataset for dataset in source_client.get_datasets(dataset_rids)}
    datasets = []
    for d in dataset_rids:
        dataset_resource = datasets_by_rid.get(d)
        if dataset_resource is None:
            raise click.UsageError(f"Dataset with RID '{d}' not found in source client.")
        # Matches the asset path, which skips archived datasets.
        if dataset_resource.is_archived:
            logger.info("Skipping archived standalone dataset '%s' (rid: %s)", dataset_resource.name, d)
            continue
        datasets.append(dataset_resource)
    return datasets


def _load_standalone_videos(source_client: NominalClient, video_rids: Any) -> list[Video]:
    if video_rids is None:
        return []

    if not isinstance(video_rids, list) or not all(isinstance(v, str) and v.strip() for v in video_rids):
        raise click.UsageError("'migration.standalone_video_rids' must be a list of strings.")

    videos_by_rid = {video.rid: video for video in source_client.get_videos(video_rids)}
    videos = []
    for v in video_rids:
        video_resource = videos_by_rid.get(v)
        if video_resource is None:
            raise click.UsageError(f"Video with RID '{v}' not found in source client.")
        # Matches the asset path, which skips archived videos.
        if video_resource.is_archived:
            logger.info("Skipping archived standalone video '%s' (rid: %s)", video_resource.name, v)
            continue
        videos.append(video_resource)
    return videos


def _load_added_labels(added_labels: Any) -> tuple[str, ...]:
    if added_labels is None:
        return ()

    if not isinstance(added_labels, list) or not all(
        isinstance(label, str) and label.strip() for label in added_labels
    ):
        raise click.UsageError("'migration.add_labels' must be a list of non-empty strings.")
    return tuple(added_labels)


def load_impersonation_config(raw: Any) -> ImpersonationConfig | None:
    if raw is None:
        return None

    if not isinstance(raw, dict):
        raise click.UsageError("'migration.impersonation' must be a mapping.")

    enabled = raw.get("enabled", False)
    if not isinstance(enabled, bool):
        raise click.UsageError("'migration.impersonation.enabled' must be a boolean.")
    if not enabled:
        return None

    unmapped_source_user_behavior = raw.get("unmapped_source_user_behavior", "service_user")
    if unmapped_source_user_behavior != "service_user":
        raise click.UsageError("'migration.impersonation.unmapped_source_user_behavior' must be 'service_user'.")

    raw_mapping = raw.get("source_to_destination_user_rids")
    if not isinstance(raw_mapping, dict) or not raw_mapping:
        raise click.UsageError("'migration.impersonation.source_to_destination_user_rids' must be a non-empty mapping.")

    source_to_destination_user_rids: dict[str, str] = {}
    for source_user_rid, destination_user_rid in raw_mapping.items():
        if not isinstance(source_user_rid, str) or not source_user_rid.strip():
            raise click.UsageError(
                "'migration.impersonation.source_to_destination_user_rids' keys must be non-empty strings."
            )
        if not isinstance(destination_user_rid, str) or not destination_user_rid.strip():
            raise click.UsageError(
                "'migration.impersonation.source_to_destination_user_rids' values must be non-empty strings."
            )
        source_to_destination_user_rids[source_user_rid] = destination_user_rid

    return ImpersonationConfig(
        enabled=True,
        source_to_destination_user_rids=source_to_destination_user_rids,
        unmapped_source_user_behavior=unmapped_source_user_behavior,
    )


def get_source_user_rid(source_resource: Any) -> str | None:
    """Resolve the source user RID for impersonation.

    This is intentionally narrow and ordered rather than a broad alias sweep:
    prefer stable top-level creator fields on the resource wrapper, then fall back
    to the latest API object and its metadata if needed.
    """
    user_rid = _extract_user_rid_from_object(source_resource)
    if user_rid is not None:
        return user_rid

    latest_api_getter = getattr(source_resource, "_get_latest_api", None)
    if callable(latest_api_getter):
        try:
            latest_api = latest_api_getter()
        except Exception:
            logger.debug("Unable to fetch latest API object while resolving source user RID.", exc_info=True)
        else:
            user_rid = _extract_user_rid_from_object(latest_api)
            if user_rid is not None:
                return user_rid

            user_rid = _extract_user_rid_from_object(getattr(latest_api, "metadata", None))
            if user_rid is not None:
                return user_rid

    return _get_dataset_owner_user_rid(source_resource)


def build_destination_client_resolver(
    destination_client: NominalClient,
    impersonation_config: ImpersonationConfig | None,
) -> DestinationClientResolver | None:
    if impersonation_config is None or not impersonation_config.enabled:
        return None
    return ImpersonatingDestinationClientResolver(destination_client, impersonation_config)


class ImpersonatingDestinationClientResolver:
    def __init__(self, destination_client: NominalClient, impersonation_config: ImpersonationConfig) -> None:
        """Create a destination client resolver backed by impersonated client caching."""
        self._destination_client = destination_client
        self._impersonation_config = impersonation_config
        self._impersonated_clients_by_user_rid: dict[str, NominalClient] = {}
        self._lock = threading.Lock()

    def __call__(self, source_resource: Any) -> NominalClient:
        source_user_rid = get_source_user_rid(source_resource)
        source_rid = getattr(source_resource, "rid", None)
        source_type = type(source_resource).__name__

        if source_user_rid is None:
            logger.debug(
                "Using destination service user for %s (rid: %s): source user RID could not be determined.",
                source_type,
                source_rid,
            )
            return self._destination_client

        destination_user_rid = self._impersonation_config.source_to_destination_user_rids.get(source_user_rid)
        if destination_user_rid is None:
            logger.debug(
                "Using destination service user for %s (rid: %s): no destination mapping for source user %s.",
                source_type,
                source_rid,
                source_user_rid,
            )
            return self._destination_client

        with self._lock:
            if destination_user_rid not in self._impersonated_clients_by_user_rid:
                logger.debug(
                    "Creating impersonated destination client for source user %s -> destination user %s.",
                    source_user_rid,
                    destination_user_rid,
                )
                self._impersonated_clients_by_user_rid[destination_user_rid] = as_user(
                    self._destination_client, destination_user_rid
                )

        logger.debug(
            "Using impersonated destination client for %s (rid: %s): source user %s -> destination user %s.",
            source_type,
            source_rid,
            source_user_rid,
            destination_user_rid,
        )
        return self._impersonated_clients_by_user_rid[destination_user_rid]


def _extract_user_rid_from_object(value: Any) -> str | None:
    if value is None:
        return None

    for attribute_name in ("created_by_rid", "author_rid"):
        nested_value = getattr(value, attribute_name, None)
        if isinstance(nested_value, str) and nested_value.strip():
            return nested_value

    for attribute_name in ("created_by", "author"):
        nested_value = getattr(value, attribute_name, None)
        nested_user_rid = _extract_user_rid_from_identity(nested_value)
        if nested_user_rid is not None:
            return nested_user_rid

    return None


def _extract_user_rid_from_identity(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value

    if value is None:
        return None

    for attribute_name in ("user_rid", "rid"):
        nested_value = getattr(value, attribute_name, None)
        if isinstance(nested_value, str) and nested_value.strip():
            return nested_value

    return None


def _get_dataset_owner_user_rid(source_resource: Any) -> str | None:
    if not isinstance(source_resource, Dataset):
        return None

    try:
        return get_dataset_owner_rid(source_resource)
    except Exception:
        logger.debug(
            "Dataset owner lookup failed while resolving source user RID for dataset %s.",
            source_resource.rid,
            exc_info=True,
        )
        return None


def _require_pinned_workspace(client: NominalClient, profile_option: str) -> Workspace:
    """Return the workspace pinned on the client's profile, failing when the profile pins none.

    An unpinned client falls back to the tenant default workspace, which in an organization with
    several workspaces may not be the workspace being migrated.
    """
    if client._clients.workspace_rid is None:
        raise click.UsageError(
            f"The {profile_option} profile must set a workspace RID so the migration covers exactly one workspace. "
            "See `nom config profile add --help`."
        )
    workspace = client.get_workspace()
    logger.info("Source workspace: %s (rid: %s)", workspace.id, workspace.rid)
    return workspace


def _require_resources_in_workspace(
    source_client: NominalClient, workspace: Workspace, migration_resources: MigrationResources
) -> None:
    """Fail when the config names a source asset, template, or checklist outside the source workspace."""
    asset_rids = set(migration_resources.source_assets)
    template_rids = {template.rid for template in migration_resources.source_standalone_templates}
    for asset_resources in migration_resources.source_assets.values():
        template_rids.update(template.rid for template in asset_resources.source_workbook_templates)
    checklist_rids = {checklist.rid for checklist in migration_resources.source_standalone_checklists}

    outside: list[str] = []
    if asset_rids:
        workspace_assets = source_client.search_assets(workspace=workspace, archive_status=ArchiveStatusFilter.ANY)
        workspace_asset_rids = {asset.rid for asset in workspace_assets}
        # Assets created along with a run are not returned by asset search, so the workspace's runs vouch for them.
        workspace_runs = source_client.search_runs(workspace=workspace, archive_status=ArchiveStatusFilter.ANY)
        workspace_asset_rids.update(rid for run in workspace_runs for rid in run.assets)
        outside.extend(sorted(asset_rids - workspace_asset_rids))
    if template_rids:
        workspace_templates = source_client.search_workbook_templates(
            workspace=workspace, archive_status=ArchiveStatusFilter.ANY
        )
        outside.extend(sorted(template_rids - {template.rid for template in workspace_templates}))
    if checklist_rids:
        workspace_checklists = source_client.search_checklists(
            workspace=workspace, archive_status=ArchiveStatusFilter.ANY
        )
        outside.extend(sorted(checklist_rids - {checklist.rid for checklist in workspace_checklists}))

    if outside:
        raise click.UsageError(
            f"Migration config names resources outside source workspace '{workspace.id}' ({workspace.rid}): "
            + ", ".join(outside)
        )


def _load_migration_config(
    source_client: NominalClient, config_path: Path
) -> tuple[
    str,
    MigrationResources,
    MigrationDatasetConfig,
    AssetInclusionConfig,
    bool,
    ImpersonationConfig | None,
    tuple[str, ...],
]:
    with config_path.open("r", encoding="utf-8") as f:
        raw: Any = yaml.safe_load(f)

    m = load_migration_block(raw)

    name = _require_non_empty_string(m.get("name"), "migration.name")
    include_dataset_files = _require_bool(m.get("include_dataset_files"), "migration.include_dataset_files")
    preserve_dataset_uuid = _require_bool(m.get("preserve_dataset_uuid"), "migration.preserve_dataset_uuid")

    set_to_demo_workbook_raw = m.get("set_to_demo_workbook", False)
    if not isinstance(set_to_demo_workbook_raw, bool):
        raise click.UsageError("'migration.set_to_demo_workbook' must be a boolean.")
    set_to_demo_workbook: bool = set_to_demo_workbook_raw

    asset_inclusion_config = AssetInclusionConfig(
        include_video=_optional_bool(m.get("include_video"), "migration.include_video", default=True),
        include_runs=_optional_bool(m.get("include_runs"), "migration.include_runs", default=True),
        include_events=_optional_bool(m.get("include_events"), "migration.include_events", default=True),
        include_attachments=_optional_bool(m.get("include_attachments"), "migration.include_attachments", default=True),
        include_checklists=_optional_bool(m.get("include_checklists"), "migration.include_checklists", default=True),
        include_workbooks=_optional_bool(m.get("include_workbooks"), "migration.include_workbooks", default=True),
        include_retention=_optional_bool(m.get("include_retention"), "migration.include_retention", default=False),
    )
    added_labels = _load_added_labels(m.get("add_labels"))

    asset_resources_by_rid = _load_asset_resources(
        source_client,
        m.get("source_asset_rids"),
        m.get("source_assets"),
    )

    standalone_workbook_templates = _load_standalone_templates(
        source_client,
        m.get("standalone_workbook_template_rids"),
    )
    standalone_checklists = _load_standalone_checklists(
        source_client,
        m.get("standalone_checklist_rids"),
    )
    standalone_datasets = _load_standalone_datasets(
        source_client,
        m.get("standalone_dataset_rids"),
    )
    standalone_video_rids = m.get("standalone_video_rids")
    if asset_inclusion_config.include_video:
        standalone_videos = _load_standalone_videos(source_client, standalone_video_rids)
    else:
        # Don't resolve videos that won't be copied, so an unreadable one can't block the migration.
        standalone_videos = []
        if standalone_video_rids:
            logger.info("include_video is false, so standalone_video_rids is ignored.")
    impersonation_config = load_impersonation_config(m.get("impersonation"))

    dataset_config = MigrationDatasetConfig(
        preserve_dataset_uuid=preserve_dataset_uuid,
        include_dataset_files=include_dataset_files,
    )

    return (
        name,
        MigrationResources(
            source_assets=asset_resources_by_rid,
            source_standalone_templates=standalone_workbook_templates,
            source_standalone_checklists=standalone_checklists,
            source_standalone_datasets=standalone_datasets,
            source_standalone_videos=standalone_videos,
        ),
        dataset_config,
        asset_inclusion_config,
        set_to_demo_workbook,
        impersonation_config,
        added_labels,
    )


def _validate_demo_workbook_metadata(source_client: NominalClient, migration_resources: MigrationResources) -> bool:
    """Validate that all source workbooks have non-empty title, description, and labels.

    Returns True if all workbooks pass validation, False otherwise.
    """
    violations: list[str] = []
    for asset_resources in migration_resources.source_assets.values():
        source_asset = asset_resources.asset
        workbooks = source_asset.search_workbooks(include_drafts=True)
        for workbook in workbooks:
            raw_notebook = workbook._get_latest_api()
            metadata = raw_notebook.metadata
            problems = []
            if not workbook.title or not workbook.title.strip():
                problems.append("empty title")
            if not workbook.description or not workbook.description.strip():
                problems.append("empty description")
            if not metadata.labels:
                problems.append("no labels")
            if problems:
                violations.append(
                    f"Workbook '{workbook.title}' (rid: {workbook.rid}) on asset '{source_asset.name}' "
                    f"(rid: {source_asset.rid}): {', '.join(problems)}"
                )

    if violations:
        for v in violations:
            logger.error("Demo workbook validation failed: %s", v)
        return False
    return True


def _update_demo_workbooks(target_client: NominalClient, runner: MigrationRunner) -> None:
    """After migration, append newly created workbook RIDs to the sandbox demo workbooks list."""
    new_workbook_rids = list(runner.migration_state.rid_mapping.get(ResourceType.WORKBOOK.value, {}).values())
    if not new_workbook_rids:
        logger.info("No new workbooks were created; skipping demo workbook update.")
        return

    workspace_rid = target_client.get_workspace().rid
    sandbox_service = target_client._clients.sandbox_workspace

    # TODO: collapse the get-merge-set below into the atomic AddDemoWorkbooks RPC (the server already implements it)
    with translate_grpc_errors():
        existing_response = sandbox_service.GetDemoWorkbooks(
            sandbox_workspace_pb2.GetDemoWorkbooksRequest(workspace_rid=workspace_rid)
        )

    combined_rids = list(dict.fromkeys([*existing_response.notebook_rids, *new_workbook_rids]))
    with translate_grpc_errors():
        sandbox_service.SetDemoWorkbooks(
            sandbox_workspace_pb2.SetDemoWorkbooksRequestWrapper(
                workspace_rid=workspace_rid,
                request=sandbox_workspace_pb2.SetDemoWorkbooksRequest(notebook_rids=combined_rids),
            )
        )
    logger.info(
        "Updated demo workbooks: %d existing + %d new = %d total",
        len(existing_response.notebook_rids),
        len(new_workbook_rids),
        len(combined_rids),
    )


@click.group(name="migrate", help="Commands to migrate resources between Nominal tenants.")
def migrate_cmd() -> None:
    pass


@migrate_cmd.command(name="copy", help="Copy resources from a source tenant to a destination tenant.")
@migration_client_options
@global_options
@click.option(
    "--config",
    "config_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to the migration config YAML file.",
)
@click.option(
    "--migration-state-path",
    "migration_state_path",
    required=False,
    default=None,
    type=click.Path(path_type=Path),
    help="Path to load/save migration state JSON for resumable migrations. Defaults to 'migration_state.json'.",
)
@click.option(
    "--max-workers",
    default=1,
    show_default=True,
    type=click.IntRange(min=1),
    help="Maximum number of top-level asset/template/checklist/dataset/video migrations to run concurrently.",
)
@click.option(
    "--video-ingest-timeout-seconds",
    default=int(DEFAULT_INGEST_POLL_TIMEOUT.total_seconds()),
    show_default=True,
    type=click.IntRange(min=0),
    help=(
        "How long to wait for a copied video to finish ingesting before recording it as incomplete "
        "and moving on. 0 waits indefinitely."
    ),
)
@click.option(
    "--dry-run",
    "dry_run",
    is_flag=True,
    default=False,
    help=(
        "Log what would be created without writing anything to the destination tenant or state file. "
        "--destination-profile is optional; without it, the destination tenant is not contacted."
    ),
)
def copy(
    clients: tuple[NominalClient, NominalClient | None],
    config_path: Path,
    migration_state_path: Path | None,
    max_workers: int,
    video_ingest_timeout_seconds: int,
    dry_run: bool,
) -> None:
    source_client, target_client = clients
    if target_client is None and not dry_run:
        raise click.UsageError("--destination-profile is required unless --dry-run is set.")
    source_workspace = _require_pinned_workspace(source_client, "--source-profile")
    logger.info("Loading migration config from: %s", config_path)
    (
        name,
        migration_resources,
        dataset_config,
        asset_inclusion_config,
        set_to_demo_workbook,
        impersonation_config,
        added_labels,
    ) = _load_migration_config(source_client, config_path)
    _require_resources_in_workspace(source_client, source_workspace, migration_resources)

    if set_to_demo_workbook:
        if target_client is None:
            logger.warning(
                "set_to_demo_workbook is true but no destination profile was given; "
                "not checking that the destination workspace is 'sandbox'."
            )
        else:
            workspace = target_client.get_workspace()
            if workspace.id != "sandbox":
                logger.error(
                    "set_to_demo_workbook is true but destination workspace displayable id is '%s', "
                    "expected 'sandbox'. Skipping migration.",
                    workspace.id,
                )
                return
        if not _validate_demo_workbook_metadata(source_client, migration_resources):
            logger.error("Demo workbook validation failed. Skipping migration.")
            return

    logger.info(
        "Processing migration config: %s (source_assets=%d, source_standalone_templates=%d, "
        "source_standalone_checklists=%d, source_standalone_datasets=%d, source_standalone_videos=%d)",
        name,
        len(migration_resources.source_assets),
        len(migration_resources.source_standalone_templates),
        len(migration_resources.source_standalone_checklists),
        len(migration_resources.source_standalone_datasets),
        len(migration_resources.source_standalone_videos),
    )
    destination_client_resolver = (
        None if target_client is None else build_destination_client_resolver(target_client, impersonation_config)
    )
    if destination_client_resolver is not None:
        logger.info("Destination impersonation is enabled for this migration config.")

    if dry_run:
        logger.info("DRY RUN mode enabled — no resources will be created on the destination tenant")

    runner = MigrationRunner(
        migration_resources=migration_resources,
        dataset_config=dataset_config,
        asset_inclusion_config=asset_inclusion_config,
        destination_client=target_client,
        destination_client_resolver=destination_client_resolver,
        user_rid_mapping=impersonation_config.source_to_destination_user_rids
        if impersonation_config is not None
        else None,
        migration_state_path=migration_state_path,
        dry_run=dry_run,
        video_ingest_timeout=(
            timedelta(seconds=video_ingest_timeout_seconds) if video_ingest_timeout_seconds > 0 else None
        ),
        added_labels=added_labels,
    )
    run_parallel_migration(runner, max_workers=max_workers)

    if set_to_demo_workbook and target_client is not None and not dry_run:
        _update_demo_workbooks(target_client, runner)


def _parse_tags(tag: Sequence[str]) -> dict[str, str]:
    """Parse repeated ``--tag key=value`` options into a dict."""
    tags: dict[str, str] = {}
    for item in tag:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise click.BadParameter(f"--tag must be key=value, got {item!r}")
        tags[key] = value
    return tags


@migrate_cmd.command(
    name="sync-channels",
    help="Backfill the channel data a destination dataset is missing, from a source dataset.",
)
@migration_client_options
@global_options
@click.option(
    "--source-dataset-rid",
    default=None,
    help="RID of the source dataset to copy data from. Required unless --phase stream.",
)
@click.option("--destination-dataset-rid", required=True, help="RID of the destination dataset to fill.")
@click.option(
    "--start", default=None, help="Window start (ISO-8601, or epoch nanoseconds). Required unless --phase stream."
)
@click.option(
    "--end", default=None, help="Window end (ISO-8601, or epoch nanoseconds). Required unless --phase stream."
)
@click.option(
    "--bucket-seconds",
    default=3600.0,
    show_default=True,
    type=click.FloatRange(min=0, min_open=True),
    help="Detection bucket width in seconds.",
)
@click.option(
    "--tag",
    multiple=True,
    help="Datascope tag filter as key=value (repeatable). Applied to detection, export, and upload.",
)
@click.option(
    "--max-retries",
    default=2,
    show_default=True,
    type=click.IntRange(min=0),
    help="Times to re-stream a still-short range after the first attempt.",
)
@click.option(
    "--settle-seconds",
    default=30.0,
    show_default=True,
    type=click.FloatRange(min=0),
    help="Wait for asynchronous ingestion to settle before re-detecting.",
)
@click.option(
    "--detect-workers",
    default=8,
    show_default=True,
    type=click.IntRange(min=1),
    help="Threads issuing batched detection (count) requests concurrently.",
)
@click.option(
    "--detect-channels-per-request",
    default=100,
    show_default=True,
    type=click.IntRange(min=1),
    help="Channels summarized per batched detection request.",
)
@click.option(
    "--output-dir",
    default=None,
    type=click.Path(file_okay=False, path_type=Path),
    help="Directory for exported CSVs. A temporary directory is used (and cleaned up) when omitted. "
    "Required for --phase download and --phase stream.",
)
@click.option(
    "--phase",
    default="all",
    show_default=True,
    type=click.Choice(["all", "plan", "download", "stream"]),
    help="Which stage(s) to run: 'all' detects+downloads+streams (with retries); 'plan' only detects "
    "and reports what would sync; 'download' exports the missing ranges to --output-dir without "
    "streaming; 'stream' streams the CSVs already in --output-dir into the destination.",
)
def sync_channels(
    clients: tuple[NominalClient, NominalClient],
    source_dataset_rid: str | None,
    destination_dataset_rid: str,
    start: str | None,
    end: str | None,
    bucket_seconds: float,
    tag: tuple[str, ...],
    max_retries: int,
    settle_seconds: float,
    detect_workers: int,
    detect_channels_per_request: int,
    output_dir: Path | None,
    phase: str,
) -> None:
    # Imported lazily so timestamp parsing stays out of the module import path.
    from nominal.ts import _SecondsNanos

    if phase in ("download", "stream") and output_dir is None:
        raise click.UsageError(f"--phase {phase} requires --output-dir (files must be persisted/read from disk)")
    if phase != "stream":
        if source_dataset_rid is None:
            raise click.UsageError("--source-dataset-rid is required unless --phase stream")
        if start is None:
            raise click.UsageError("--start is required unless --phase stream")
        if end is None:
            raise click.UsageError("--end is required unless --phase stream")

    source_client, destination_client = clients
    source_dataset = source_client.get_dataset(source_dataset_rid) if source_dataset_rid else None
    destination_dataset = destination_client.get_dataset(destination_dataset_rid)

    start_ns = _SecondsNanos.from_flexible(start).to_nanoseconds() if start else 0
    end_ns = _SecondsNanos.from_flexible(end).to_nanoseconds() if end else 0
    tags = _parse_tags(tag)
    options = ChannelSyncOptions(
        bucket=int(bucket_seconds * 1_000_000_000),
        tags=tags or None,
        max_retries=max_retries,
        settle_seconds=settle_seconds,
        detect_workers=detect_workers,
        detect_channels_per_request=detect_channels_per_request,
        output_dir=output_dir,
        phase=phase,  # type: ignore[arg-type]  # click.Choice constrains to the Literal members
    )

    report = sync_missing_channel_data(source_dataset, source_client, destination_dataset, start_ns, end_ns, options)

    logger.info(
        "Sync complete: examined=%d skipped_unsupported=%d missing=%d synced=%d points_streamed=%d still_short=%d",
        report.channels_examined,
        report.channels_skipped_unsupported,
        report.channels_missing,
        report.channels_synced,
        report.points_streamed,
        len(report.still_short),
    )
    for entry in report.still_short:
        logger.warning(
            "Still short: channel=%r tags=%s range=[%d, %d)",
            entry.channel,
            entry.tags,
            entry.time_range[0],
            entry.time_range[1],
        )


def _categorize_workbooks(workbooks: Sequence[Workbook]) -> tuple[set[str], set[str]]:
    single: set[str] = set()
    multi: set[str] = set()
    for workbook in workbooks:
        rids = workbook.run_rids or workbook.asset_rids
        if rids:
            (single if len(rids) == 1 else multi).add(workbook.rid)
    return single, multi


def _log_dataset_file_counts(datasets: Sequence[Dataset]) -> None:
    file_counts = [sum(1 for _ in dataset.list_files()) for dataset in datasets]
    logger.info("  Dataset files: %d", sum(file_counts))
    logger.info("  Datasets with files: %d", sum(1 for count in file_counts if count > 0))


def _log_rid_count_with_examples(description: str, rids: Collection[str]) -> None:
    logger.info("  %s: %d", description, len(rids))
    for rid in sorted(rids)[:3]:
        logger.info("    e.g. %s", rid)


def _collect_asset_scoped_resources(
    client: NominalClient, asset_rids: Iterable[str]
) -> tuple[dict[str, Dataset], set[str]]:
    """Return the datasets by RID and the video RIDs that the given assets' data scopes reach."""
    datasets_by_rid: dict[str, Dataset] = {}
    video_rids: set[str] = set()
    for asset_rid in asset_rids:
        for _data_scope, scope in client.get_asset(asset_rid).list_data_scopes():
            if isinstance(scope, Video):
                video_rids.add(scope.rid)
            else:
                datasets_by_rid[scope.rid] = scope
    return datasets_by_rid, video_rids


@migrate_cmd.command(name="prep", help="Count in-scope and out-of-scope resources and generate a migration config.")
@client_options
@global_options
@click.option(
    "--name",
    "migration_name",
    required=True,
    help="Name for the migration (written into the generated config file).",
)
@click.option(
    "--output",
    "output_path",
    required=True,
    type=click.Path(dir_okay=False, path_type=Path),
    help="Path where the generated migration config YAML will be written.",
)
@click.option(
    "--add-label",
    "added_labels",
    multiple=True,
    help=(
        "Label to add to every resource the migration creates, written to add_labels in the generated config. "
        "Pass once for each label to be added."
    ),
)
@click.option(
    "--include-dataset-files",
    "include_dataset_files",
    is_flag=True,
    default=False,
    help=(
        "Count the ingested files on every in-scope dataset and set include_dataset_files: true in the "
        "generated config. Lists files once per dataset, so prep takes longer on tenants with many datasets."
    ),
)
def prep(
    client: NominalClient,
    migration_name: str,
    output_path: Path,
    added_labels: tuple[str, ...],
    include_dataset_files: bool,
) -> None:
    """Count resources on a tenant to determine migration scope and generate a starter config."""
    if any(not label.strip() for label in added_labels):
        raise click.BadParameter("labels must be non-empty.", param_hint="'--add-label'")
    _require_pinned_workspace(client, "--profile")

    logger.info("In-scope migration numbers:")

    runs = client.search_runs()
    logger.info("  Total runs: %d", len(runs))

    workbooks = client.search_workbooks(include_drafts=True)
    workbooks_with_single_asset_run, workbooks_with_multi_asset_run = _categorize_workbooks(workbooks)

    logger.info("  Workbooks with single asset/run: %d", len(workbooks_with_single_asset_run))

    manually_created_assets: Sequence[Asset] = client.search_assets()
    logger.info("  Manually-created assets: %d", len(manually_created_assets))

    manually_created_asset_rids = {a.rid for a in manually_created_assets}
    archived_asset_rids = {a.rid for a in client.search_assets(archive_status=ArchiveStatusFilter.ARCHIVED)}
    all_assets: set[str] = set(manually_created_asset_rids)
    auto_created_assets: set[str] = set()

    for run in runs:
        asset_rid = run.assets[0]
        if asset_rid not in manually_created_asset_rids and asset_rid not in archived_asset_rids:
            auto_created_assets.add(asset_rid)
            all_assets.add(asset_rid)

    _log_rid_count_with_examples("Auto-created assets", auto_created_assets)
    logger.info("  All assets: %d", len(all_assets))

    datasets = client.search_datasets()
    logger.info("  Total datasets: %d", len(datasets))

    videos = client.search_videos()
    logger.info("  Total videos: %d", len(videos))

    datasets_with_assets, video_rids_with_assets = _collect_asset_scoped_resources(client, all_assets)
    logger.info("  Datasets with assets: %d", len(datasets_with_assets))
    logger.info("  Videos with assets: %d", len(video_rids_with_assets))

    workbook_templates = client.search_workbook_templates(archive_status=ArchiveStatusFilter.NOT_ARCHIVED)
    logger.info("  Workbook templates (non-archived): %d", len(workbook_templates))
    logger.info("  Workbooks with multiple asset/runs: %d", len(workbooks_with_multi_asset_run))

    # Datasets with no data scope on a non-archived asset are not reached through an asset,
    # so the generated config lists them as standalone datasets.
    orphaned_datasets: dict[str, Dataset] = {d.rid: d for d in datasets if d.rid not in datasets_with_assets}
    _log_rid_count_with_examples("Orphaned datasets (migrated as standalone datasets)", orphaned_datasets.keys())

    # Videos are matched the same way: no data scope on a non-archived asset means a standalone video.
    orphaned_video_rids = sorted(v.rid for v in videos if v.rid not in video_rids_with_assets)
    _log_rid_count_with_examples("Orphaned videos (migrated as standalone videos)", orphaned_video_rids)

    if include_dataset_files:
        # Copy skips archived datasets on an asset, so their files are not counted.
        in_scope = [d for d in datasets_with_assets.values() if not d.is_archived]
        _log_dataset_file_counts([*in_scope, *orphaned_datasets.values()])

    logger.info("Out-of-scope migration numbers:")

    streaming_checklists = client.list_streaming_checklists()
    logger.info("  Streaming checklists: %d", len(streaming_checklists))

    containerized_extractors = client.search_containerized_extractors()
    logger.info("  Containerized extractors: %d", len(containerized_extractors))

    config = {
        "migration": {
            "name": migration_name,
            "include_dataset_files": include_dataset_files,
            "preserve_dataset_uuid": True,
            "include_video": True,
            "include_runs": True,
            "include_events": True,
            "include_attachments": True,
            "include_checklists": True,
            "include_workbooks": True,
            "include_retention": False,
            "set_to_demo_workbook": False,
            "add_labels": list(added_labels),
            "source_asset_rids": [{"asset_rid": rid} for rid in sorted(all_assets)],
            "standalone_workbook_template_rids": [t.rid for t in workbook_templates],
            "standalone_checklist_rids": [],
            "standalone_dataset_rids": sorted(orphaned_datasets),
            "standalone_video_rids": orphaned_video_rids,
        }
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        yaml.dump(config, f, default_flow_style=False, sort_keys=False)
    logger.info("Wrote migration config to %s", output_path)


@migrate_cmd.command(
    name="summary",
    help="Summarize a migration as a markdown table. Fully offline: no profiles or tokens required.",
)
@global_options
@click.option(
    "--from-config",
    "config_paths",
    multiple=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Migration config YAML for an offline size check. Repeat the flag to summarize several configs.",
)
@click.option(
    "--from-log",
    "log_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Captured 'nom migrate copy --dry-run' log to tally would-create lines from.",
)
@click.option(
    "--from-state",
    "state_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Migration-state JSON to count created resources from.",
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(dir_okay=False, path_type=Path),
    help="File to append the markdown summary to, e.g. $GITHUB_STEP_SUMMARY.",
)
def summary(
    config_paths: tuple[Path, ...],
    log_path: Path | None,
    state_path: Path | None,
    output_path: Path | None,
) -> None:
    """Emit a markdown summary of a migration from a config, dry-run log, or state file."""
    rendered = build_summary(config_paths, log_path, state_path)
    click.echo(rendered)
    if output_path is not None:
        with output_path.open("a", encoding="utf-8") as f:
            f.write(rendered + "\n")
