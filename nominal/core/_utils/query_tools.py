from __future__ import annotations

import logging
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Callable, Iterable, Mapping, Sequence, TypeVar

from nominal_api import (
    api,
    scout_checks_api,
    scout_notebook_api,
    scout_template_api,
    scout_video_api,
)

from nominal._utils.iterator_tools import batched
from nominal.core._checklist_types import Priority
from nominal.core._event_types import EventType, SearchEventOriginType
from nominal.core._utils.api_tools import rid_from_instance_or_string
from nominal.core._utils.api_types import NominalProperties
from nominal.core._utils.properties import check_property_value
from nominal.protos.asset.v2 import asset_pb2
from nominal.protos.authentication.users.v1 import users_pb2
from nominal.protos.authorization.markings.v1 import markings_pb2
from nominal.protos.datasets.v1 import dataset_files_pb2, datasets_pb2
from nominal.protos.event.v2 import event_pb2
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2
from nominal.protos.registry.v2 import registry_pb2
from nominal.protos.run.v1 import run_service_pb2
from nominal.protos.secrets.v1 import secrets_pb2
from nominal.protos.types import types_pb2
from nominal.ts import IntegralNanosecondsUTC, _SecondsNanos

if TYPE_CHECKING:
    from nominal.core.container_image import ContainerImageStatus
    from nominal.core.dataset import Dataset
    from nominal.core.ingestion_job import IngestionJobStatus
    from nominal.core.user import User


logger = logging.getLogger(__name__)

_QueryT = TypeVar("_QueryT")
_MAX_QUERY_CHILDREN = 100
_MAX_TAGS_PER_FILE_FILTER = 100
_MAX_RIDS_PER_INGEST_JOB_FILTER = 1000


class AssetMatch(Enum):
    """How a set of asset rids should be matched when searching for events.

    Use ALL to require an event to reference every given asset (rids ANDed together),
    or ANY to match events referencing at least one of the given assets (rids ORed together).
    """

    ALL = "ALL"
    ANY = "ANY"


class ArchiveStatusFilter(Enum):
    """Filter for archive status in search methods.

    Use ARCHIVED to return only archived items, NOT_ARCHIVED for only non-archived items,
    or ANY to return items regardless of archive status.
    """

    ARCHIVED = "ARCHIVED"
    NOT_ARCHIVED = "NOT_ARCHIVED"
    ANY = "ANY"

    def to_api_archived_statuses(self) -> list[api.ArchivedStatus]:
        """Convert to a list of conjure ArchivedStatus values for use in search requests."""
        # TODO: delete once the remaining conjure search paths migrate to gRPC
        # (to_proto_archived_statuses is the successor).
        if self == ArchiveStatusFilter.ARCHIVED:
            return [api.ArchivedStatus.ARCHIVED]
        elif self == ArchiveStatusFilter.NOT_ARCHIVED:
            return [api.ArchivedStatus.NOT_ARCHIVED]
        else:  # ANY
            return [api.ArchivedStatus.ARCHIVED, api.ArchivedStatus.NOT_ARCHIVED]

    def to_proto_archived_statuses(self) -> list[types_pb2.ArchivedStatus.ValueType]:
        """Convert to a list of proto ArchivedStatus values for use in gRPC search requests."""
        if self == ArchiveStatusFilter.ARCHIVED:
            return [types_pb2.ArchivedStatus.ARCHIVED]
        elif self == ArchiveStatusFilter.NOT_ARCHIVED:
            return [types_pb2.ArchivedStatus.NOT_ARCHIVED]
        else:  # ANY
            return [types_pb2.ArchivedStatus.ARCHIVED, types_pb2.ArchivedStatus.NOT_ARCHIVED]


def _numeric_equality(name: str, value: float) -> types_pb2.NumericPropertyPredicate:
    return types_pb2.NumericPropertyPredicate(name=name, operator=types_pb2.EQ, value=value)


def _backfill_dataset_archive_query_clause(archive_status: ArchiveStatusFilter) -> datasets_pb2.DatasetQuery:
    match archive_status:
        case ArchiveStatusFilter.NOT_ARCHIVED:
            return datasets_pb2.DatasetQuery(is_archived=False)
        case ArchiveStatusFilter.ARCHIVED:
            return datasets_pb2.DatasetQuery(is_archived=True)
        case ArchiveStatusFilter.ANY:
            # An explicit OR avoids relying on server defaults for an absent archive filter.
            states = [datasets_pb2.DatasetQuery(is_archived=True), datasets_pb2.DatasetQuery(is_archived=False)]
            return datasets_pb2.DatasetQuery(**{"or": datasets_pb2.DatasetQueryList(queries=states)})  # type: ignore[arg-type]
    raise ValueError(f"Unexpected archive status for dataset search: {archive_status}")


def _backfill_workbook_draft_query_clause(include_drafts: bool) -> scout_notebook_api.SearchNotebooksQuery:
    if include_drafts:
        return scout_notebook_api.SearchNotebooksQuery(
            or_=[
                scout_notebook_api.SearchNotebooksQuery(draft_state=True),
                scout_notebook_api.SearchNotebooksQuery(draft_state=False),
            ]
        )
    else:
        return scout_notebook_api.SearchNotebooksQuery(draft_state=False)


def _backfill_workbook_archive_query_clause(
    archive_status: ArchiveStatusFilter,
) -> scout_notebook_api.SearchNotebooksQuery:
    # TODO(drake): remove once search workbooks endpoint takes modern archive status flag
    match archive_status:
        case ArchiveStatusFilter.NOT_ARCHIVED:
            return scout_notebook_api.SearchNotebooksQuery(archived=False)
        case ArchiveStatusFilter.ARCHIVED:
            return scout_notebook_api.SearchNotebooksQuery(archived=True)
        case ArchiveStatusFilter.ANY:  # explicit OR to avoid relying on server defaults
            return scout_notebook_api.SearchNotebooksQuery(
                or_=[
                    scout_notebook_api.SearchNotebooksQuery(archived=True),
                    scout_notebook_api.SearchNotebooksQuery(archived=False),
                ]
            )

    raise ValueError(f"Unexpected archive_status for workbook search: {archive_status}")


def _backfill_workbook_template_archive_query_clause(
    archive_status: ArchiveStatusFilter,
) -> scout_template_api.SearchTemplatesQuery:
    # TODO(drake): remove once search templates endpoint takes modern archive status flag
    # SearchTemplatesRequest has no archived_statuses field; filter via query.
    # ANY uses an explicit OR to avoid relying on server defaults when no clause is present.
    match archive_status:
        case ArchiveStatusFilter.NOT_ARCHIVED:
            return scout_template_api.SearchTemplatesQuery(is_archived=False)
        case ArchiveStatusFilter.ARCHIVED:
            return scout_template_api.SearchTemplatesQuery(is_archived=True)
        case ArchiveStatusFilter.ANY:
            return scout_template_api.SearchTemplatesQuery(
                or_=[
                    scout_template_api.SearchTemplatesQuery(is_archived=True),
                    scout_template_api.SearchTemplatesQuery(is_archived=False),
                ]
            )

    raise ValueError(f"Unexpected archive_status for workbook template search: {archive_status}")


def create_search_markings_query(id_substring: str | None = None) -> markings_pb2.SearchMarkingsQuery:
    """Build a marking search query. With no arguments, matches every marking in the organization."""
    queries = []
    if id_substring is not None:
        queries.append(markings_pb2.SearchMarkingsQuery(id_exact_substring_search=id_substring))
    # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
    # Unlike most search queries in this API, `and` holds a message wrapping the list, not a repeated field.
    return markings_pb2.SearchMarkingsQuery(
        **{"and": markings_pb2.SearchMarkingsQueryList(queries=queries)}  # type: ignore[arg-type]
    )


def create_search_secrets_query(
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: Mapping[str, str] | None = None,
    workspace_rid: str | None = None,
) -> secrets_pb2.SearchSecretsQuery:
    queries = []
    if search_text is not None:
        queries.append(secrets_pb2.SearchSecretsQuery(search_text=search_text))
    if labels is not None:
        for label in labels:
            queries.append(secrets_pb2.SearchSecretsQuery(label=label))
    if properties is not None:
        for name, value in properties.items():
            queries.append(secrets_pb2.SearchSecretsQuery(property=types_pb2.Property(name=name, value=value)))
    if workspace_rid is not None:
        queries.append(secrets_pb2.SearchSecretsQuery(workspace=workspace_rid))
    # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
    return secrets_pb2.SearchSecretsQuery(**{"and": queries})  # type: ignore[arg-type]


def create_search_videos_query(
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: Mapping[str, str] | None = None,
    workspace_rid: str | None = None,
) -> scout_video_api.SearchVideosQuery:
    queries = []
    if search_text is not None:
        queries.append(scout_video_api.SearchVideosQuery(search_text=search_text))
    if labels is not None:
        for label in labels:
            queries.append(scout_video_api.SearchVideosQuery(label=label))
    if properties is not None:
        for name, value in properties.items():
            queries.append(scout_video_api.SearchVideosQuery(property=api.Property(name=name, value=value)))
    if workspace_rid is not None:
        queries.append(scout_video_api.SearchVideosQuery(workspace=workspace_rid))
    return scout_video_api.SearchVideosQuery(and_=queries)


def create_search_users_query(
    exact_match: str | None = None,
    search_text: str | None = None,
) -> users_pb2.SearchUsersQuery:
    queries = []
    if exact_match is not None:
        queries.append(users_pb2.SearchUsersQuery(exact_email=exact_match))
    if search_text is not None:
        queries.append(users_pb2.SearchUsersQuery(search_text=search_text))

    # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
    return users_pb2.SearchUsersQuery(
        **{"and": users_pb2.SearchUsersQueries(queries=queries)}  # type: ignore[arg-type]
    )


def create_search_container_images_query(
    tag: str | None = None,
    status: ContainerImageStatus | None = None,
    extractor_rid: str | None = None,
) -> registry_pb2.SearchFilter | None:
    """Build a v2 registry SearchFilter for searching for nominal-hosted container images."""
    filters = []
    if tag is not None:
        filters.append(registry_pb2.SearchFilter(tag=registry_pb2.TagFilter(tag=tag)))
    if status is not None:
        filters.append(registry_pb2.SearchFilter(status=registry_pb2.StatusFilter(status=status._to_proto())))
    if extractor_rid is not None:
        filters.append(registry_pb2.SearchFilter(extractor=registry_pb2.ExtractorFilter(extractor_rid=extractor_rid)))

    if len(filters) == 0:
        return None
    elif len(filters) == 1:
        return filters[0]
    else:
        # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
        return registry_pb2.SearchFilter(
            **{"and": registry_pb2.AndFilter(clauses=filters)}  # type: ignore[arg-type]
        )


def create_search_assets_query(
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: NominalProperties | None = None,
    exact_substring: str | None = None,
    workspace_rid: str | None = None,
    type_rids: Sequence[str] | None = None,
) -> asset_pb2.SearchAssetsQuery:
    queries = []
    if type_rids is not None:
        queries.append(asset_pb2.SearchAssetsQuery(asset_types=asset_pb2.AssetTypesFilter(asset_types=list(type_rids))))
    if search_text is not None:
        queries.append(asset_pb2.SearchAssetsQuery(search_text=search_text))
    if exact_substring is not None:
        queries.append(asset_pb2.SearchAssetsQuery(exact_substring=exact_substring))
    if labels is not None:
        for label in labels:
            queries.append(asset_pb2.SearchAssetsQuery(label=label))
    if properties:
        for name, value in properties.items():
            match check_property_value(value, name=name):
                case str() as text:
                    queries.append(asset_pb2.SearchAssetsQuery(property=types_pb2.Property(name=name, value=text)))
                case float() as number:
                    queries.append(asset_pb2.SearchAssetsQuery(numeric_property=_numeric_equality(name, number)))
    if workspace_rid is not None:
        queries.append(asset_pb2.SearchAssetsQuery(workspace=workspace_rid))

    # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
    return asset_pb2.SearchAssetsQuery(
        **{"and": asset_pb2.SearchAssetsQueryList(queries=queries)}  # type: ignore[arg-type]
    )


def _bounded_query_group(clauses: Sequence[_QueryT], make_group: Callable[[Sequence[_QueryT]], _QueryT]) -> _QueryT:
    """Group nonempty clauses within the 100-child limit on dataset, dataset-file, and ingest-job queries."""
    while len(clauses) > _MAX_QUERY_CHILDREN:
        clauses = [make_group(group) for group in batched(clauses, _MAX_QUERY_CHILDREN)]
    return make_group(clauses)


def _ingest_job_rid_filter(
    rids: Iterable[str], make_filter: Callable[[Sequence[str]], ingest_jobs_pb2.IngestJobFilter]
) -> ingest_jobs_pb2.IngestJobFilter:
    """Match any of the given RIDs, including when they span multiple filter arms."""
    unique_rids = dict.fromkeys(rids)
    if len(unique_rids) <= _MAX_RIDS_PER_INGEST_JOB_FILTER:
        return make_filter(list(unique_rids))

    logger.warning(
        "Splitting %d distinct ingest-job search RIDs into groups of up to %d.",
        len(unique_rids),
        _MAX_RIDS_PER_INGEST_JOB_FILTER,
    )
    filters = [make_filter(group) for group in batched(unique_rids, _MAX_RIDS_PER_INGEST_JOB_FILTER)]
    return _bounded_query_group(
        filters,
        lambda children: ingest_jobs_pb2.IngestJobFilter(
            **{"or": ingest_jobs_pb2.IngestJobFilterList(filters=children)}  # type: ignore[arg-type]
        ),
    )


def create_search_ingest_jobs_query(
    *,
    datasets: Sequence[Dataset | str] | None = None,
    created_by: Sequence[User | str] | None = None,
    statuses: Sequence[IngestionJobStatus] | None = None,
    search_text: str | None = None,
    start_time_after: str | datetime | IntegralNanosecondsUTC | None = None,
    start_time_before: str | datetime | IntegralNanosecondsUTC | None = None,
    workspace_rid: str | None = None,
) -> ingest_jobs_pb2.IngestJobFilter | None:
    filters: list[ingest_jobs_pb2.IngestJobFilter] = []
    if datasets:
        filters.append(
            _ingest_job_rid_filter(
                map(rid_from_instance_or_string, datasets),
                lambda rids: ingest_jobs_pb2.IngestJobFilter(
                    dataset_rids=ingest_jobs_pb2.IngestJobDatasetRidsFilter(dataset_rids=rids)
                ),
            )
        )
    if created_by:
        filters.append(
            _ingest_job_rid_filter(
                map(rid_from_instance_or_string, created_by),
                lambda rids: ingest_jobs_pb2.IngestJobFilter(
                    created_by=ingest_jobs_pb2.IngestJobCreatorRidsFilter(user_rids=rids)
                ),
            )
        )
    if statuses:
        status_filter = ingest_jobs_pb2.IngestJobStatusFilter(
            statuses=[status._to_proto() for status in dict.fromkeys(statuses)]
        )
        filters.append(ingest_jobs_pb2.IngestJobFilter(statuses=status_filter))
    if search_text:
        filters.append(ingest_jobs_pb2.IngestJobFilter(origin_path_contains=search_text))
    if start_time_after is not None or start_time_before is not None:
        bounds = ingest_jobs_pb2.IngestJobCreateTimeRange()
        if start_time_after is not None:
            bounds.at_or_after.CopyFrom(_SecondsNanos.from_flexible(start_time_after).to_google_timestamp())
        if start_time_before is not None:
            bounds.before.CopyFrom(_SecondsNanos.from_flexible(start_time_before).to_google_timestamp())
        filters.append(ingest_jobs_pb2.IngestJobFilter(create_time_range=bounds))
    if workspace_rid is not None:
        filters.append(ingest_jobs_pb2.IngestJobFilter(workspace_rid=workspace_rid))
    if not filters:
        return None
    if len(filters) == 1:
        return filters[0]
    return ingest_jobs_pb2.IngestJobFilter(
        **{"and": ingest_jobs_pb2.IngestJobFilterList(filters=filters)}  # type: ignore[arg-type]
    )


def create_search_checklists_query(
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: Mapping[str, str] | None = None,
    author: str | None = None,
    assignee: str | None = None,
    workspace_rid: str | None = None,
    asset_type_rids: Sequence[str] | None = None,
) -> scout_checks_api.ChecklistSearchQuery:
    queries = [scout_checks_api.ChecklistSearchQuery(is_published=True)]
    if asset_type_rids:
        queries.append(scout_checks_api.ChecklistSearchQuery(asset_types=list(asset_type_rids)))
    if search_text is not None:
        queries.append(scout_checks_api.ChecklistSearchQuery(search_text=search_text))
    if labels is not None:
        for label in labels:
            queries.append(scout_checks_api.ChecklistSearchQuery(label=label))
    if properties is not None:
        for prop_key, prop_value in properties.items():
            queries.append(scout_checks_api.ChecklistSearchQuery(property=api.Property(prop_key, prop_value)))
    if author is not None:
        queries.append(scout_checks_api.ChecklistSearchQuery(author_rid=author))
    if assignee is not None:
        queries.append(scout_checks_api.ChecklistSearchQuery(assignee_rid=assignee))
    if workspace_rid is not None:
        queries.append(scout_checks_api.ChecklistSearchQuery(workspace=workspace_rid))
    return scout_checks_api.ChecklistSearchQuery(and_=queries)


def create_search_dataset_files_query(
    start: str | datetime | IntegralNanosecondsUTC | None = None,
    end: str | datetime | IntegralNanosecondsUTC | None = None,
    file_tags: Mapping[str, str] | None = None,
) -> dataset_files_pb2.DatasetFileQuery:
    time_range = dataset_files_pb2.TimeRangeFilter()
    if start is not None:
        time_range.start.seconds = _SecondsNanos.from_flexible(start).to_whole_seconds()
    if end is not None:
        time_range.end.seconds = _SecondsNanos.from_flexible(end).to_whole_seconds()

    # With no filters, an unbounded range matches all files, including those without bounds.
    range_query = dataset_files_pb2.DatasetFileQuery(data_time_range=time_range)
    if not file_tags:
        return range_query
    if len(file_tags) > _MAX_TAGS_PER_FILE_FILTER:
        logger.warning(
            "Splitting %d dataset-file search tags into filters of up to %d tags each.",
            len(file_tags),
            _MAX_TAGS_PER_FILE_FILTER,
        )
    clauses = [range_query] if start is not None or end is not None else []
    for group in batched(file_tags.items(), _MAX_TAGS_PER_FILE_FILTER):
        clauses.append(
            dataset_files_pb2.DatasetFileQuery(additional_file_tags=dataset_files_pb2.FileTagFilter(tags=dict(group)))
        )

    if len(clauses) == 1:
        return clauses[0]
    return _bounded_query_group(
        clauses,
        lambda children: dataset_files_pb2.DatasetFileQuery(
            **{"and": dataset_files_pb2.DatasetFileQueryList(queries=children)}  # type: ignore[arg-type]
        ),
    )


def create_search_datasets_query(
    exact_match: str | None = None,
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: NominalProperties | None = None,
    ingested_before_inclusive: str | datetime | IntegralNanosecondsUTC | None = None,
    ingested_after_inclusive: str | datetime | IntegralNanosecondsUTC | None = None,
    workspace_rid: str | None = None,
    archive_status: ArchiveStatusFilter = ArchiveStatusFilter.NOT_ARCHIVED,
) -> datasets_pb2.DatasetQuery:
    queries = [_backfill_dataset_archive_query_clause(archive_status)]
    if search_text is not None:
        queries.append(datasets_pb2.DatasetQuery(search_text=search_text))
    if exact_match is not None:
        queries.append(datasets_pb2.DatasetQuery(exact_name=exact_match))
    if labels is not None:
        queries.extend(datasets_pb2.DatasetQuery(label=label) for label in labels)
    if properties is not None:
        for name, value in properties.items():
            match check_property_value(value, name=name):
                case str() as text:
                    queries.append(datasets_pb2.DatasetQuery(property=types_pb2.Property(name=name, value=text)))
                case float() as number:
                    queries.append(datasets_pb2.DatasetQuery(numeric_property=_numeric_equality(name, number)))
    if ingested_before_inclusive is not None:
        timestamp = _SecondsNanos.from_flexible(ingested_before_inclusive).to_google_timestamp()
        queries.append(datasets_pb2.DatasetQuery(created_at_or_before=timestamp))
    if ingested_after_inclusive is not None:
        timestamp = _SecondsNanos.from_flexible(ingested_after_inclusive).to_google_timestamp()
        queries.append(datasets_pb2.DatasetQuery(created_at_or_after=timestamp))
    if workspace_rid is not None:
        queries.append(datasets_pb2.DatasetQuery(workspace_rid=workspace_rid))
    if len(queries) > _MAX_QUERY_CHILDREN:
        logger.warning(
            "Splitting %d dataset search clauses into groups of up to %d.", len(queries), _MAX_QUERY_CHILDREN
        )
    return _bounded_query_group(
        queries,
        lambda children: datasets_pb2.DatasetQuery(
            **{"and": datasets_pb2.DatasetQueryList(queries=children)}  # type: ignore[arg-type]
        ),
    )


def create_search_runs_query(  # noqa: PLR0912
    start: str | datetime | IntegralNanosecondsUTC | None = None,
    end: str | datetime | IntegralNanosecondsUTC | None = None,
    name_substring: str | None = None,
    labels: Sequence[str] | None = None,
    properties: NominalProperties | None = None,
    exact_match: str | None = None,
    search_text: str | None = None,
    created_after: str | datetime | IntegralNanosecondsUTC | None = None,
    created_before: str | datetime | IntegralNanosecondsUTC | None = None,
    asset_rid: str | None = None,
    run_prefix: str | None = None,
    workspace_rid: str | None = None,
    asset_type_rids: Sequence[str] | None = None,
) -> run_service_pb2.SearchQuery:
    queries = []
    if asset_type_rids:
        queries.append(
            run_service_pb2.SearchQuery(asset_types=run_service_pb2.AssetTypesFilter(asset_types=asset_type_rids))
        )
    if asset_rid is not None:
        queries.append(run_service_pb2.SearchQuery(assets=run_service_pb2.AssetsFilter(assets=[asset_rid])))
    if run_prefix is not None:
        queries.append(run_service_pb2.SearchQuery(run_prefix=run_prefix))
    if start is not None:
        start_time = _SecondsNanos.from_flexible(start).to_run_proto()
        queries.append(
            run_service_pb2.SearchQuery(
                start_time=run_service_pb2.TimeframeFilter(
                    custom=run_service_pb2.CustomTimeframeFilter(start_time=start_time, end_time=None)
                )
            )
        )
    if end is not None:
        end_time = _SecondsNanos.from_flexible(end).to_run_proto()
        queries.append(
            run_service_pb2.SearchQuery(
                end_time=run_service_pb2.TimeframeFilter(
                    custom=run_service_pb2.CustomTimeframeFilter(start_time=None, end_time=end_time)
                )
            )
        )
    if created_after is not None or created_before is not None:
        created_after_time = (
            _SecondsNanos.from_flexible(created_after).to_run_proto() if created_after is not None else None
        )
        created_before_time = (
            _SecondsNanos.from_flexible(created_before).to_run_proto() if created_before is not None else None
        )
        queries.append(
            run_service_pb2.SearchQuery(
                created_at=run_service_pb2.TimeframeFilter(
                    custom=run_service_pb2.CustomTimeframeFilter(
                        start_time=created_after_time, end_time=created_before_time
                    )
                )
            )
        )
    if name_substring is not None:
        queries.append(run_service_pb2.SearchQuery(exact_match=name_substring))
    if labels:
        queries.append(
            run_service_pb2.SearchQuery(
                labels=run_service_pb2.LabelsFilter(labels=list(labels), operator=run_service_pb2.SetOperator.AND)
            )
        )
    if properties:
        for name, value in properties.items():
            match check_property_value(value, name=name):
                case str() as text:
                    string_filter = run_service_pb2.PropertiesFilter(name=name, values=[text])
                    queries.append(run_service_pb2.SearchQuery(properties=string_filter))
                case float() as number:
                    queries.append(run_service_pb2.SearchQuery(numeric_property=_numeric_equality(name, number)))
    if exact_match is not None:
        queries.append(run_service_pb2.SearchQuery(exact_match=exact_match))
    if search_text is not None:
        queries.append(run_service_pb2.SearchQuery(search_text=search_text))
    if workspace_rid is not None:
        queries.append(run_service_pb2.SearchQuery(workspace=workspace_rid))
    return run_service_pb2.SearchQuery(all_of=run_service_pb2.SearchQueryList(queries=queries))


def create_search_workbooks_query(
    exact_match: str | None = None,
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: Mapping[str, str] | None = None,
    asset_rid: str | None = None,
    exact_asset_rids: Sequence[str] | None = None,
    author_rid: str | None = None,
    run_rid: str | None = None,
    workspace_rid: str | None = None,
    archive_status: ArchiveStatusFilter = ArchiveStatusFilter.NOT_ARCHIVED,
    include_drafts: bool = False,
) -> scout_notebook_api.SearchNotebooksQuery:
    queries = [
        _backfill_workbook_archive_query_clause(archive_status),
        _backfill_workbook_draft_query_clause(include_drafts),
    ]

    if exact_match is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(exact_match=exact_match))

    if search_text is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(search_text=search_text))

    if asset_rid is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(asset_rid=asset_rid))

    if exact_asset_rids is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(exact_asset_rids=[*exact_asset_rids]))

    if author_rid is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(author_rid=author_rid))

    if run_rid is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(run_rid=run_rid))

    if labels:
        for label in labels:
            queries.append(scout_notebook_api.SearchNotebooksQuery(label=label))

    if properties:
        for key, value in properties.items():
            queries.append(scout_notebook_api.SearchNotebooksQuery(property=api.Property(key, value)))

    if workspace_rid is not None:
        queries.append(scout_notebook_api.SearchNotebooksQuery(workspace=workspace_rid))

    return scout_notebook_api.SearchNotebooksQuery(and_=queries)


def create_search_workbook_templates_query(
    exact_match: str | None = None,
    search_text: str | None = None,
    labels: Sequence[str] | None = None,
    properties: Mapping[str, str] | None = None,
    created_by: str | None = None,
    published: bool | None = None,
    workspace_rid: str | None = None,
    archive_status: ArchiveStatusFilter = ArchiveStatusFilter.NOT_ARCHIVED,
) -> scout_template_api.SearchTemplatesQuery:
    queries = [_backfill_workbook_template_archive_query_clause(archive_status)]

    if exact_match is not None:
        queries.append(scout_template_api.SearchTemplatesQuery(exact_match=exact_match))

    if search_text is not None:
        queries.append(scout_template_api.SearchTemplatesQuery(search_text=search_text))

    if created_by is not None:
        queries.append(scout_template_api.SearchTemplatesQuery(created_by=created_by))

    if labels:
        for label in labels:
            queries.append(scout_template_api.SearchTemplatesQuery(label=label))

    if properties:
        for key, value in properties.items():
            queries.append(scout_template_api.SearchTemplatesQuery(property=api.Property(key, value)))

    if published is not None:
        queries.append(scout_template_api.SearchTemplatesQuery(is_published=published))

    if workspace_rid is not None:
        queries.append(scout_template_api.SearchTemplatesQuery(workspace=workspace_rid))

    return scout_template_api.SearchTemplatesQuery(and_=queries)


def create_search_events_query(  # noqa: PLR0912
    search_text: str | None = None,
    after: str | datetime | IntegralNanosecondsUTC | None = None,
    before: str | datetime | IntegralNanosecondsUTC | None = None,
    asset_rids: Iterable[str] | None = None,
    asset_match: AssetMatch = AssetMatch.ALL,
    labels: Iterable[str] | None = None,
    properties: NominalProperties | None = None,
    created_by_rid: str | None = None,
    workbook_rid: str | None = None,
    data_review_rid: str | None = None,
    assignee_rid: str | None = None,
    event_type: EventType | None = None,
    priority: Priority | None = None,
    origin_types: Iterable[SearchEventOriginType] | None = None,
    workspace_rid: str | None = None,
) -> event_pb2.SearchQuery:
    queries = []
    if search_text is not None:
        queries.append(event_pb2.SearchQuery(search_text=search_text))
    if after is not None:
        queries.append(event_pb2.SearchQuery(after=_SecondsNanos.from_flexible(after).to_proto()))
    if before is not None:
        queries.append(event_pb2.SearchQuery(before=_SecondsNanos.from_flexible(before).to_proto()))
    if asset_rids:
        if asset_match is AssetMatch.ANY:
            queries.append(
                event_pb2.SearchQuery(
                    assets=event_pb2.AssetsFilter(assets=list(asset_rids), operator=event_pb2.OR),
                )
            )
        else:
            for asset in asset_rids:
                queries.append(event_pb2.SearchQuery(asset=asset))
    if labels:
        for label in labels:
            queries.append(event_pb2.SearchQuery(label=label))
    if properties:
        for name, value in properties.items():
            match check_property_value(value, name=name):
                case str() as text:
                    queries.append(event_pb2.SearchQuery(property=types_pb2.Property(name=name, value=text)))
                case float() as number:
                    queries.append(event_pb2.SearchQuery(numeric_property=_numeric_equality(name, number)))
    if created_by_rid:
        queries.append(event_pb2.SearchQuery(created_by=created_by_rid))
    if workbook_rid is not None:
        queries.append(event_pb2.SearchQuery(workbook=workbook_rid))
    if data_review_rid is not None:
        queries.append(event_pb2.SearchQuery(data_review=data_review_rid))
    if assignee_rid is not None:
        queries.append(event_pb2.SearchQuery(assignee=assignee_rid))
    if event_type is not None:
        queries.append(event_pb2.SearchQuery(event_type=event_type._to_proto()))
    if priority is not None:
        queries.append(event_pb2.SearchQuery(priority=priority._to_proto()))
    if origin_types:
        origin_type_filter = event_pb2.OriginTypesFilter(
            operator=event_pb2.OR, origin_types=[origin_type._to_proto() for origin_type in origin_types]
        )
        queries.append(event_pb2.SearchQuery(origin_types=origin_type_filter))
    if workspace_rid is not None:
        queries.append(event_pb2.SearchQuery(workspace=workspace_rid))

    # `and` is a Python keyword, and generated typing stubs cannot expose it as a named argument.
    return event_pb2.SearchQuery(
        **{"and": event_pb2.SearchQueryList(queries=queries)}  # type: ignore[arg-type]
    )
