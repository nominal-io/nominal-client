from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Mapping

from nominal.core import NominalClient
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.checklist import Checklist
from nominal.experimental.migration.dry_run import would_create_message
from nominal.experimental.migration.migrator.base import Migrator, ResourceCopyOptions
from nominal.experimental.migration.resource_type import ResourceType
from nominal.protos.checklists.v1 import checklists_pb2

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChecklistCopyOptions(ResourceCopyOptions):
    """Override fields when copying the latest checklist definition.

    Pass ``CheckInput`` messages for ``new_checks`` and ``ChecklistVariable`` messages for
    ``new_checklist_variables``. Import both from ``nominal.protos.checklists.v1.checklists_pb2``.
    Omitting either override copies the corresponding source collection. An empty list clears it.
    """

    new_title: str | None = None
    new_commit_message: str | None = None
    new_assignee_rid: str | None = None
    """Destination-side user RID; bypasses the context's source→destination user mapping."""
    new_description: str | None = None
    new_checks: list[checklists_pb2.CheckInput] | None = None
    new_properties: Mapping[str, str] | None = None
    new_labels: list[str] | None = None
    new_checklist_variables: list[checklists_pb2.ChecklistVariable] | None = None
    new_is_published: bool | None = None


class ChecklistMigrator(Migrator[Checklist, ChecklistCopyOptions]):
    @property
    def resource_type(self) -> ResourceType:
        return ResourceType.CHECKLIST

    def clone(self, source: Checklist) -> Checklist:
        raise NotImplementedError("Checklist does not support clone(); use copy_from().")

    def default_copy_options(self) -> ChecklistCopyOptions:
        return ChecklistCopyOptions()

    def _get_existing_destination_resource(self, destination_client: NominalClient, mapped_rid: str) -> Checklist:
        return destination_client.get_checklist(mapped_rid)

    def _copy_from_impl(self, source: Checklist, options: ChecklistCopyOptions) -> Checklist:
        existing_checklist = self.get_existing_destination_resource(source)
        if existing_checklist is not None:
            return existing_checklist

        definition = source._get_latest_api()
        metadata = definition.metadata
        checks = options.new_checks
        if checks is None:
            checks = [_check_input(entry) for entry in definition.entries]

        assignee_rid = options.new_assignee_rid
        if assignee_rid is None:
            assignee_rid = self.ctx.map_user_rid(metadata.assignee_rid)
        workspace_rid = self.ctx.destination_workspace_rid_for(source)
        if self.ctx.dry_run:
            logger.info(would_create_message(self.resource_type), source.name, source.rid)
            self.record_mapping(self.resource_type, source.rid, source.rid)
            return source

        client = self.destination_client_for(source)
        request = checklists_pb2.CreateChecklistRequest(
            checklist_metadata=checklists_pb2.ChecklistMetadata(
                title=options.new_title if options.new_title is not None else metadata.title,
                description=options.new_description if options.new_description is not None else metadata.description,
                assignee_rid=assignee_rid or client.get_user().rid,
                properties=options.new_properties if options.new_properties is not None else metadata.properties,
                labels=self.ctx.destination_labels(metadata.labels, override=options.new_labels),
                is_published=options.new_is_published
                if options.new_is_published is not None
                else metadata.is_published,
            ),
            checks=checks,
            variables=options.new_checklist_variables
            if options.new_checklist_variables is not None
            else definition.variables,
            commit_message=options.new_commit_message
            if options.new_commit_message is not None
            else definition.commit.message,
            workspace_rid=workspace_rid,
        )
        with translate_grpc_errors():
            created = client._clients.checklist.CreateChecklist(request).checklist
        checklist = Checklist._from_proto(client._clients, created)
        self.record_mapping(self.resource_type, source.rid, checklist.rid)
        return checklist

    def _get_resource_name(self, resource: Checklist) -> str:
        return resource.name


def _check_input(entry: checklists_pb2.ChecklistEntry) -> checklists_pb2.CheckInput:
    """Keep lineage and condition presence, leaving the destination to assign a new check RID."""
    if not entry.HasField("check"):
        raise ValueError("Unsupported checklist entry")
    check = entry.check
    return checklists_pb2.CheckInput(
        check_lineage_rid=check.check_lineage_rid or None,
        title=check.title,
        description=check.description,
        auto_generated_title=check.auto_generated_title if check.HasField("auto_generated_title") else None,
        auto_generated_description=check.auto_generated_description
        if check.HasField("auto_generated_description")
        else None,
        priority=check.priority,
        generated_event_type=check.generated_event_type,
        generated_event_labels=check.generated_event_labels,
        condition=check.condition if check.HasField("condition") else None,
    )
