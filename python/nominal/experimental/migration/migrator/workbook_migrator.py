from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from functools import partial
from typing import Callable, Iterable, Iterator, Mapping, Sequence, cast

from conjure_python_client._serde.decoder import ConjureDecoder
from conjure_python_client._serde.encoder import ConjureEncoder
from nominal_api import api as nominal_api
from nominal_api import scout_notebook_api, scout_workbookcommon_api

from nominal.core import NominalClient
from nominal.core._clientsbunch import ClientsBunch
from nominal.core.workbook import Workbook
from nominal.experimental.id_utils.id_utils import UUID_RE
from nominal.experimental.migration.dry_run import would_create_message
from nominal.experimental.migration.migrator.attachment_migrator import AttachmentMigrator
from nominal.experimental.migration.migrator.base import Migrator, ResourceCopyOptions
from nominal.experimental.migration.resource_type import ResourceType
from nominal.experimental.migration.utils.conjure_clone_utils import clone_conjure_objects_with_rid_overrides
from nominal.experimental.migration.utils.retry_utils import retry_transient

logger = logging.getLogger(__name__)

ATTACHMENT_RID_PATTERN = re.compile(rf"ri\.attachments\.[^.]+\.attachment\.{UUID_RE}")


WorkbookBatchRunner = Callable[[Iterable[Callable[[], None]]], None]


class _RunsNotMigratedError(ValueError):
    def __init__(self, workbook_rid: str, run_rids: list[str]) -> None:
        super().__init__(f"Run RIDs not provided for workbook {workbook_rid}: {run_rids}")
        self.run_rids = run_rids


@dataclass(frozen=True)
class WorkbookCopyOptions(ResourceCopyOptions):
    source_to_destination_asset_rid_mapping: Mapping[str, str] = field(default_factory=dict)
    source_to_destination_run_rid_mapping: Mapping[str, str] = field(default_factory=dict)
    new_labels: Sequence[str] | None = None
    new_properties: Mapping[str, str] | None = None
    # source run rids that were intentionally not migrated (archived); the workbook is
    # migrated with only its remaining runs instead of failing on the missing mapping
    archived_run_rids: frozenset[str] = frozenset()


class WorkbookMigrator(Migrator[Workbook, WorkbookCopyOptions]):
    @property
    def resource_type(self) -> ResourceType:
        return ResourceType.WORKBOOK

    def clone(self, source: Workbook) -> Workbook:
        """Not supported — workbooks must be copied with an explicit RID mapping via copy_from."""
        raise NotImplementedError("Workbook clone is unsupported; use copy_from with destination asset/run.")

    def default_copy_options(self) -> WorkbookCopyOptions | None:
        return None

    def _get_existing_destination_resource(self, destination_client: NominalClient, mapped_rid: str) -> Workbook:
        return destination_client.get_workbook(mapped_rid)

    def _copy_from_impl(
        self, source: Workbook, options: WorkbookCopyOptions, raw_notebook: scout_notebook_api.Notebook | None = None
    ) -> Workbook:
        existing_workbook = self.get_existing_destination_resource(source)
        if existing_workbook is not None:
            return existing_workbook

        if raw_notebook is None:
            raw_notebook = source._clients.notebook.get(source._clients.auth_header, source.rid)

        source_run_rids = raw_notebook.metadata.data_scope.run_rids or []
        source_asset_rids = raw_notebook.metadata.data_scope.asset_rids or []

        archived_scope_run_rids = sorted(r for r in source_run_rids if r in options.archived_run_rids)
        if archived_scope_run_rids:
            remaining_run_rids = [r for r in source_run_rids if r not in options.archived_run_rids]
            if not remaining_run_rids:
                raise ValueError(f"Workbook {source.rid} references only archived runs: {archived_scope_run_rids}")
            logger.warning(
                "Workbook %s references archived run(s) %s — migrating with only its unarchived runs; "
                "content referencing the archived run(s) will not be preserved",
                source.rid,
                archived_scope_run_rids,
            )
            source_run_rids = remaining_run_rids

        if source_run_rids:
            missing = [r for r in source_run_rids if r not in options.source_to_destination_run_rid_mapping]
            if missing:
                raise _RunsNotMigratedError(source.rid, missing)
            data_scope = scout_notebook_api.NotebookDataScope(
                run_rids=[options.source_to_destination_run_rid_mapping[r] for r in source_run_rids], asset_rids=None
            )
        else:
            missing = [r for r in source_asset_rids if r not in options.source_to_destination_asset_rid_mapping]
            if missing:
                raise ValueError(f"Asset RIDs not provided for workbook {source.rid}: {missing}")
            data_scope = scout_notebook_api.NotebookDataScope(
                run_rids=None,
                asset_rids=[options.source_to_destination_asset_rid_mapping[r] for r in source_asset_rids],
            )

        return self._copy_workbook(source, raw_notebook, data_scope, options)

    def _copy_workbook(
        self,
        source: Workbook,
        raw_notebook: scout_notebook_api.Notebook,
        data_scope: scout_notebook_api.NotebookDataScope,
        options: WorkbookCopyOptions,
    ) -> Workbook:
        """Create a new workbook in the destination by find/replacing RIDs in the source content.

        Handles RID substitution, content attachment migration, preview image migration,
        and metadata (labels/properties) propagation.
        """
        content_v2 = raw_notebook.content_v2
        content = (content_v2.workbook if content_v2 is not None else None) or raw_notebook.content
        if content is None:
            raise ValueError(f"Missing content for workbook {source.rid}")

        if self.ctx.dry_run:
            logger.info(would_create_message(ResourceType.WORKBOOK), raw_notebook.metadata.title, source.rid)
            self.ctx.migration_state.record_mapping(ResourceType.WORKBOOK, source.rid, source.rid)
            return source

        new_layout, new_content = clone_conjure_objects_with_rid_overrides(
            (raw_notebook.layout, content),
            rid_overrides={
                **options.source_to_destination_asset_rid_mapping,
                **options.source_to_destination_run_rid_mapping,
            },
        )
        new_content = self._migrate_content_attachments(source, new_content)

        destination_client = self.destination_client_for(source)
        dest_clients = destination_client._clients
        request = scout_notebook_api.CreateNotebookRequest(
            title=raw_notebook.metadata.title,
            description=raw_notebook.metadata.description,
            is_draft=raw_notebook.metadata.is_draft,
            state_as_json="{}",
            data_scope=data_scope,
            layout=new_layout,
            content_v2=scout_workbookcommon_api.UnifiedWorkbookContent(workbook=new_content),
            event_refs=[],
            labels=self.ctx.destination_labels(raw_notebook.metadata.labels, override=options.new_labels),
            properties=dict(
                options.new_properties if options.new_properties is not None else raw_notebook.metadata.properties
            ),
            workspace=dest_clients.resolve_default_workspace_rid(),
        )
        raw_new_notebook = dest_clients.notebook.create(dest_clients.auth_header, request)
        new_workbook = Workbook._from_conjure(dest_clients, raw_new_notebook)

        self.ctx.migration_state.record_mapping(ResourceType.WORKBOOK, source.rid, new_workbook.rid)

        self._migrate_preview_image(source, new_workbook, raw_notebook.metadata.preview_image)
        return new_workbook

    def _migrate_content_attachments(
        self,
        source: Workbook,
        content: scout_workbookcommon_api.WorkbookContent,
    ) -> scout_workbookcommon_api.WorkbookContent:
        """Migrate attachment RIDs embedded in workbook content (e.g. images in markdown panels).

        Attachment RIDs appear inside markdown strings, so they cannot be handled by the structured
        RID find/replace in clone_conjure_objects_with_rid_overrides — a regex pass is needed.
        """
        content_json = json.dumps(ConjureEncoder.do_encode(content))
        attachment_rids = set(ATTACHMENT_RID_PATTERN.findall(content_json))
        if not attachment_rids:
            return content

        source_clients = cast(ClientsBunch, source._clients)
        attachment_migrator = AttachmentMigrator(self.ctx)
        rid_map: dict[str, str] = {}
        for old_rid in attachment_rids:
            new_attachment = attachment_migrator.migrate_by_rid(source_clients, old_rid)
            rid_map[old_rid] = new_attachment.rid
            logger.debug("Migrated content attachment %s -> %s", old_rid, new_attachment.rid)

        def _replace_rid(match: re.Match[str]) -> str:
            return rid_map.get(match.group(0), match.group(0))

        content_json = ATTACHMENT_RID_PATTERN.sub(_replace_rid, content_json)
        result: scout_workbookcommon_api.WorkbookContent = ConjureDecoder().do_decode(
            json.loads(content_json), scout_workbookcommon_api.WorkbookContent
        )
        return result

    def _migrate_preview_image(
        self, source: Workbook, dest: Workbook, preview_image: nominal_api.ThemeAwareImage | None
    ) -> None:
        """Migrate preview attachments and update the destination workbook with their new RIDs."""
        if preview_image is None:
            return

        preview_rids: set[str] = set()
        for rid in (preview_image.light, preview_image.dark):
            if rid is not None and ATTACHMENT_RID_PATTERN.fullmatch(rid):
                preview_rids.add(rid)

        if not preview_rids:
            return

        source_clients = cast(ClientsBunch, source._clients)
        attachment_migrator = AttachmentMigrator(self.ctx)
        rid_map: dict[str, str] = {}
        for old_rid in preview_rids:
            new_attachment = attachment_migrator.migrate_by_rid(source_clients, old_rid)
            rid_map[old_rid] = new_attachment.rid
            logger.debug("Migrated preview image attachment %s -> %s", old_rid, new_attachment.rid)

        dest_clients = self.destination_client_for(source)._clients
        dest_clients.notebook.update_metadata(
            dest_clients.auth_header,
            scout_notebook_api.UpdateNotebookMetadataRequest(
                preview_image=nominal_api.ThemeAwareImage(
                    light=(
                        rid_map.get(preview_image.light, preview_image.light)
                        if preview_image.light is not None
                        else None
                    ),
                    dark=(
                        rid_map.get(preview_image.dark, preview_image.dark) if preview_image.dark is not None else None
                    ),
                ),
            ),
            dest.rid,
        )

        logger.info("Migrated preview image for workbook %s", dest.title)

    def migrate_deferred_workbooks(
        self,
        source_clients_by_asset_rid: Mapping[str, ClientsBunch],
        *,
        run_batch: WorkbookBatchRunner | None = None,
    ) -> None:
        """Copy deferred workbooks after the asset and run mappings are complete.

        A resumed workbook may be in both queues. Each batch must finish before the next starts.
        By default, copies run serially.
        """
        for copies in (
            self._deferred_asset_workbooks(source_clients_by_asset_rid),
            self._deferred_run_workbooks(source_clients_by_asset_rid),
        ):
            if run_batch is None:
                for copy in copies:
                    copy()
            else:
                run_batch(copies)

    def _deferred_asset_workbooks(
        self, source_clients_by_asset_rid: Mapping[str, ClientsBunch]
    ) -> Iterator[Callable[[], None]]:
        state = self.ctx.migration_state
        pending = state.pending_multi_asset_workbooks.copy()
        if not pending:
            return
        logger.info("Migrating %d deferred multi-asset workbook(s)", len(pending))
        options = WorkbookCopyOptions(
            source_to_destination_asset_rid_mapping=state.rid_mapping.get(ResourceType.ASSET.value, {})
        )

        def copy(rid: str, clients: ClientsBunch) -> None:
            if self._copy_deferred_workbook(rid, clients, options):
                state.clear_pending_multi_asset_workbook(rid)
                logger.info("Migrated multi-asset workbook %s", rid)

        for rid, assets in pending.items():
            clients = self._resolve_source_clients(rid, assets, source_clients_by_asset_rid)
            if clients is not None:
                yield partial(copy, rid, clients)

    def _deferred_run_workbooks(
        self, source_clients_by_asset_rid: Mapping[str, ClientsBunch]
    ) -> Iterator[Callable[[], None]]:
        state = self.ctx.migration_state
        pending = state.pending_multi_run_workbooks.copy()
        if not pending:
            return
        logger.info("Migrating %d deferred multi-run workbook(s)", len(pending))
        options = WorkbookCopyOptions(
            source_to_destination_asset_rid_mapping=state.rid_mapping.get(ResourceType.ASSET.value, {}),
            source_to_destination_run_rid_mapping=state.rid_mapping.get(ResourceType.RUN.value, {}),
            archived_run_rids=frozenset(state.archived_run_rids),
        )
        clients = next(iter(source_clients_by_asset_rid.values()), None)

        def copy(rid: str, source_clients: ClientsBunch) -> None:
            if self._copy_deferred_workbook(rid, source_clients, options):
                state.clear_pending_multi_run_workbook(rid)
                logger.info("Migrated multi-run workbook %s", rid)

        for rid, runs in pending.items():
            if runs and all(run in options.archived_run_rids for run in runs):
                reason = f"all of its runs are archived: {sorted(set(runs))}"
                logger.warning("Skipping multi-run workbook %s: %s", rid, reason)
                state.record_workbook_skip_and_clear_pending(rid, reason)
            elif clients is None:
                logger.warning("No source assets available to fetch multi-run workbook %s — skipping", rid)
            else:
                yield partial(copy, rid, clients)

    def _copy_deferred_workbook(
        self, workbook_rid: str, source_clients: ClientsBunch, options: WorkbookCopyOptions
    ) -> bool:
        """Copy one deferred workbook, returning whether it succeeded.

        Retry transient failures here. Record a remaining failure as a skip so other workbooks still copy.
        The caller keeps the pending entry, so a rerun retries the workbook; one that uses runs not
        yet migrated waits for the migration that copies them.
        """

        def copy() -> None:
            raw_notebook = source_clients.notebook.get(source_clients.auth_header, workbook_rid)
            source = Workbook._from_conjure(source_clients, raw_notebook)
            self.ctx.run_singleflight(
                source_resource=source,
                source_rid=workbook_rid,
                fn=partial(self._copy_from_impl, source, options, raw_notebook),
            )

        try:
            retry_transient(copy, description=f"copy of deferred workbook {workbook_rid}")
        except _RunsNotMigratedError as error:
            reason = f"waiting for runs not yet migrated: {error.run_rids}"
            logger.warning("Deferring workbook %s: %s", workbook_rid, reason)
            self.ctx.migration_state.set_skip(ResourceType.WORKBOOK, workbook_rid, reason)
            return False
        except Exception as error:
            logger.exception("Failed to copy deferred workbook (rid: %s)", workbook_rid)
            self.ctx.migration_state.set_skip(ResourceType.WORKBOOK, workbook_rid, f"copy failed: {error}")
            return False
        self.ctx.migration_state.set_skip(ResourceType.WORKBOOK, workbook_rid, None)
        return True

    def _resolve_source_clients(
        self,
        workbook_rid: str,
        source_asset_rids: list[str],
        source_clients_by_asset_rid: Mapping[str, ClientsBunch],
    ) -> ClientsBunch | None:
        for asset_rid in source_asset_rids:
            clients = source_clients_by_asset_rid.get(asset_rid)
            if clients is not None:
                return clients
        logger.warning(
            "Could not resolve source client for multi-asset workbook %s "
            "(none of its assets are in migration resources) — skipping",
            workbook_rid,
        )
        return None

    def _get_resource_name(self, resource: Workbook) -> str:
        return resource.title
