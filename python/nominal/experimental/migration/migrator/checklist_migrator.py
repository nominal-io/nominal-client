from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Mapping

from nominal_api import scout_checks_api

from nominal.core import NominalClient
from nominal.core.checklist import Checklist
from nominal.experimental.checklist_utils.checklist_utils import (
    _create_checklist_with_content,
    _to_create_checklist_entries,
    _to_unresolved_checklist_variables,
)
from nominal.experimental.migration.dry_run import would_create_message
from nominal.experimental.migration.migrator.base import Migrator, ResourceCopyOptions
from nominal.experimental.migration.resource_type import ResourceType

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChecklistCopyOptions(ResourceCopyOptions):
    new_title: str | None = None
    new_commit_message: str | None = None
    new_assignee_rid: str | None = None
    """Destination-side user RID; bypasses the context's source→destination user mapping."""
    new_description: str | None = None
    new_checks: list[scout_checks_api.CreateChecklistEntryRequest] | None = None
    new_properties: Mapping[str, str] | None = None
    new_labels: list[str] | None = None
    new_checklist_variables: list[scout_checks_api.UnresolvedChecklistVariable] | None = None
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

        # The copy path consumes Conjure check expressions and variables.
        api_source_checklist = source._clients._legacy_checklist.get(source._clients.auth_header, source.rid)
        commit_message = (
            options.new_commit_message
            if options.new_commit_message is not None
            else api_source_checklist.commit.message
        )
        title = options.new_title if options.new_title is not None else source.name
        description = options.new_description if options.new_description is not None else source.description
        checks = (
            options.new_checks
            if options.new_checks is not None
            else _to_create_checklist_entries(api_source_checklist.checks)
        )
        properties = (
            options.new_properties if options.new_properties is not None else api_source_checklist.metadata.properties
        )
        labels = self.ctx.destination_labels(api_source_checklist.metadata.labels, override=options.new_labels)
        checklist_variables = (
            options.new_checklist_variables
            if options.new_checklist_variables is not None
            else _to_unresolved_checklist_variables(api_source_checklist.checklist_variables)
        )
        is_published = (
            options.new_is_published
            if options.new_is_published is not None
            else api_source_checklist.metadata.is_published
        )
        # The assignee is a request field, not a calling identity, so impersonation headers can't
        # set it — translate the source assignee through the user RID mapping instead. An unmapped
        # assignee falls back to the creating user (the impersonated author or the service user).
        assignee_rid = options.new_assignee_rid
        if assignee_rid is None:
            source_assignee_rid = api_source_checklist.metadata.assignee_rid
            assignee_rid = self.ctx.map_user_rid(source_assignee_rid)
            if assignee_rid is None and source_assignee_rid:
                logger.debug(
                    "No destination mapping for source assignee %s on checklist %s; "
                    "the destination assignee will default to the creating user.",
                    source_assignee_rid,
                    source.rid,
                )
        workspace_rid = self.ctx.destination_workspace_rid_for(source)

        if self.ctx.dry_run:
            logger.info(would_create_message(self.resource_type), source.name, source.rid)
            self.ctx.migration_state.record_mapping(self.resource_type, source.rid, source.rid)
            return source

        new_checklist = _create_checklist_with_content(
            client=self.destination_client_for(source),
            commit_message=commit_message,
            assignee_rid=assignee_rid,
            title=title,
            description=description,
            checks=checks,
            properties=properties,
            labels=labels,
            checklist_variables=checklist_variables,
            is_published=is_published,
            workspace=workspace_rid,
        )
        self.ctx.migration_state.record_mapping(self.resource_type, source.rid, new_checklist.rid)
        return new_checklist

    def _get_resource_name(self, resource: Checklist) -> str:
        return resource.name
