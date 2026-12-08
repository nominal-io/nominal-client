from unittest.mock import MagicMock, patch

import grpc
import pytest
from nominal_api import scout_checks_api, scout_versioning_api

from nominal.core import Asset, AssetType, Dataset, Priority
from nominal.core._utils.query_tools import (
    ArchiveStatusFilter,
    create_search_users_query,
)
from nominal.core.client import NominalClient, WorkspaceSearchType
from nominal.core.ingestion_job import IngestionJob, IngestionJobStatus
from nominal.core.user import User
from nominal.exceptions import NominalError
from nominal.protos.asset.v2 import asset_pb2
from nominal.protos.authentication.users.v1 import users_pb2
from nominal.protos.datasets.v1 import datasets_pb2
from nominal.protos.event.v2 import event_pb2
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2
from nominal.protos.run.v1 import run_service_pb2


@pytest.mark.parametrize("use_object", [False, True])
def test_search_runs_asset_and_prefix_filters(use_object: bool) -> None:
    """Asset objects and RIDs produce the same combined prefix and workspace constraints."""
    clients = MagicMock()
    clients.resolve_workspace.return_value.rid = "workspace"
    clients.run.SearchRuns.return_value = run_service_pb2.SearchRunsResponse()
    client = NominalClient(_clients=clients)
    asset = Asset(
        rid="asset",
        name="Aircraft",
        description=None,
        properties={},
        labels=[],
        created_at=0,
        is_archived=False,
        _clients=clients,
    )

    client.search_runs(asset=asset if use_object else asset.rid, run_prefix="FLIGHT", workspace="workspace")

    request = clients.run.SearchRuns.call_args.args[0]
    assert request.query.all_of.queries == [
        run_service_pb2.SearchQuery(assets=run_service_pb2.AssetsFilter(assets=["asset"])),
        run_service_pb2.SearchQuery(run_prefix="FLIGHT"),
        run_service_pb2.SearchQuery(workspace="workspace"),
    ]


def test_empty_type_selection_matches_no_runs_or_checklists() -> None:
    """An empty selection must never issue an unrestricted search."""
    clients = MagicMock()
    client = NominalClient(_clients=clients)
    assert client.search_runs(asset_types=[]) == []
    assert client.search_checklists(asset_types=[]) == []
    clients.run.SearchRuns.assert_not_called()
    clients.checklist.search.assert_not_called()


def test_search_runs_with_multiple_asset_types() -> None:
    """Combine mixed asset type objects and RIDs into a single run filter alongside the run prefix."""
    clients = MagicMock()
    clients.run.SearchRuns.return_value = run_service_pb2.SearchRunsResponse()
    client = NominalClient(_clients=clients)
    kind = AssetType._from_proto(clients, asset_pb2.Type(rid="airframe"))

    client.search_runs(asset_types=[kind, "engine"], run_prefix="FT", workspace=WorkspaceSearchType.ALL)

    queries = clients.run.SearchRuns.call_args.args[0].query.all_of.queries
    assert run_service_pb2.SearchQuery(run_prefix="FT") in queries
    assert (
        run_service_pb2.SearchQuery(asset_types=run_service_pb2.AssetTypesFilter(asset_types=["airframe", "engine"]))
        in queries
    )


def test_search_runs_treats_a_single_type_rid_as_one_filter_value() -> None:
    """A bare RID denotes one asset type even though Python strings are sequences."""
    clients = MagicMock()
    clients.run.SearchRuns.return_value = run_service_pb2.SearchRunsResponse()
    NominalClient(_clients=clients).search_runs(asset_types="engine", workspace=WorkspaceSearchType.ALL)
    clauses = clients.run.SearchRuns.call_args.args[0].query.all_of.queries
    assert [list(clause.asset_types.asset_types) for clause in clauses if clause.HasField("asset_types")] == [
        ["engine"]
    ]


def test_search_checklists_with_multiple_asset_types() -> None:
    """Keep published and label constraints when searching for checklists applicable to both types."""
    clients = MagicMock()
    hit = scout_checks_api.SearchVersionedChecklist(
        rid="checklist",
        checks=[],
        commit=scout_versioning_api.Commit(
            id="rev",
            resource_rid="checklist",
            is_working_state=False,
            message="Add preflight checks",
            committed_by="user",
            committed_at="now",
        ),
        metadata=scout_checks_api.ChecklistMetadata(
            asset_type_rids=["airframe", "engine", "pump"],
            assignee_rid="user",
            author_rid="user",
            created_at="now",
            description="",
            is_archived=False,
            is_published=True,
            labels=["preflight"],
            properties={},
            title="Preflight",
        ),
    )
    clients.checklist.search.return_value = scout_checks_api.SearchVersionedChecklistPage(values=[hit])
    client = NominalClient(_clients=clients)
    kind = AssetType._from_proto(clients, asset_pb2.Type(rid="airframe"))

    (checklist,) = client.search_checklists(
        asset_types=[kind, "engine"], labels=["preflight"], workspace=WorkspaceSearchType.ALL
    )

    assert tuple(checklist.asset_type_rids) == ("airframe", "engine", "pump")
    assert checklist.commit_id == "rev"
    assert checklist.commit_message == "Add preflight checks"

    clauses = clients.checklist.search.call_args.args[1].query.and_
    assert any(clause.asset_types == ["airframe", "engine"] for clause in clauses)
    assert any(clause.label == "preflight" for clause in clauses)
    assert any(clause.is_published for clause in clauses)


def test_search_events_priority_preserves_asset_scope() -> None:
    """The public search combines P0 disposition priority with the requested asset scope."""
    clients = MagicMock()
    clients.resolve_workspace.return_value.rid = "workspace"
    clients.event.SearchEvents.return_value = event_pb2.SearchEventsResponse()
    client = NominalClient(_clients=clients)

    client.search_events(assets=["asset"], priority=Priority.P0, workspace="workspace")

    request = clients.event.SearchEvents.call_args.args[0]
    assert request.query == event_pb2.SearchQuery(
        **{
            "and": event_pb2.SearchQueryList(
                queries=[
                    event_pb2.SearchQuery(asset="asset"),
                    event_pb2.SearchQuery(priority=event_pb2.P0),
                    event_pb2.SearchQuery(workspace="workspace"),
                ]
            )
        }
    )


def test_search_data_reviews_passes_archive_status():
    """NominalClient.search_data_reviews forwards archive_status to the shared data-review iterator."""
    client = NominalClient(_clients=MagicMock())

    with patch("nominal.core.client._iter_search_data_reviews", return_value=iter(())) as mock_reviews:
        result = client.search_data_reviews(archive_status=ArchiveStatusFilter.ANY)

    assert result == []
    mock_reviews.assert_called_once()
    assert mock_reviews.call_args.kwargs["archive_status"] == ArchiveStatusFilter.ANY


def test_search_ingestion_jobs_combines_filters_and_resolves_workspace() -> None:
    """The public filter arguments preserve creator, status, origin, workspace, and creation time constraints."""
    clients = MagicMock()
    clients.resolve_workspace.return_value.rid = "workspace"
    clients.ingest_jobs.SearchIngestJobs.return_value = ingest_jobs_pb2.SearchIngestJobsResponse()
    client = NominalClient(_clients=clients)

    assert (
        client.search_ingestion_jobs(
            datasets=[Dataset._from_proto(clients, datasets_pb2.Dataset(rid="ds1")), "ds2", "ds1"],
            created_by=[User(rid="user", display_name="Pilot", email="pilot@example.com"), "user"],
            statuses=[IngestionJobStatus.FAILED] * 17,
            search_text="flight",
            start_time_after=0,
            start_time_before=123,
            workspace="input",
        )
        == []
    )

    clients.resolve_workspace.assert_called_once_with("input")
    request = clients.ingest_jobs.SearchIngestJobs.call_args.args[0]
    filters = {leaf.WhichOneof("filter"): leaf for leaf in getattr(request.filter, "and").filters}
    assert list(filters["dataset_rids"].dataset_rids.dataset_rids) == ["ds1", "ds2"]
    assert list(filters["created_by"].created_by.user_rids) == ["user"]
    assert list(filters["statuses"].statuses.statuses) == [ingest_jobs_pb2.INGEST_JOB_STATUS_FAILED]
    assert filters["origin_path_contains"].origin_path_contains == "flight"
    bounds = filters["create_time_range"].create_time_range
    assert bounds.HasField("at_or_after") and bounds.at_or_after.ToNanoseconds() == 0
    assert bounds.before.ToNanoseconds() == 123
    assert filters["workspace_rid"].workspace_rid == "workspace"


def test_search_ingestion_jobs_matches_any_dataset_and_any_creator_across_batches() -> None:
    """Each RID group matches any listed RID even when both lists exceed one filter arm."""
    clients = MagicMock()
    clients.ingest_jobs.SearchIngestJobs.return_value = ingest_jobs_pb2.SearchIngestJobsResponse()
    rids = [f"rid-{i}" for i in range(1001)]
    repeated = [*rids, rids[0]]
    NominalClient(_clients=clients).search_ingestion_jobs(
        datasets=repeated, created_by=repeated, workspace=WorkspaceSearchType.ALL
    )

    clients.ingest_jobs.SearchIngestJobs.assert_called_once()
    query = clients.ingest_jobs.SearchIngestJobs.call_args.args[0].filter
    datasets, creators = getattr(query, "and").filters
    assert [list(child.dataset_rids.dataset_rids) for child in getattr(datasets, "or").filters] == [
        rids[:1000],
        rids[1000:],
    ]
    assert [list(child.created_by.user_rids) for child in getattr(creators, "or").filters] == [rids[:1000], rids[1000:]]


def test_search_ingestion_jobs_loads_paths_on_first_read_until_refresh() -> None:
    """Reading one search result loads all its paths and leaves other results untouched."""
    clients = MagicMock()
    service = clients.ingest_jobs
    job = ingest_jobs_pb2.IngestJob(rid="job", status=ingest_jobs_pb2.INGEST_JOB_STATUS_IN_PROGRESS)
    service.SearchIngestJobs.return_value = ingest_jobs_pb2.SearchIngestJobsResponse(
        ingest_jobs=[job, ingest_jobs_pb2.IngestJob(rid="other")]
    )
    service.ListIngestJobOrigins.side_effect = [
        ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["first", "first"], next_page_token="next"),
        ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["last"]),
    ]

    result, _ = NominalClient(_clients=clients).search_ingestion_jobs(workspace=WorkspaceSearchType.ALL, search_text="")
    assert not service.SearchIngestJobs.call_args.args[0].HasField("filter")
    assert result.status is IngestionJobStatus.IN_PROGRESS
    assert "origin_files" not in repr(result)
    service.ListIngestJobOrigins.assert_not_called()
    paths = result.origin_files
    assert paths == ("first", "first", "last")
    assert result.origin_files is paths
    assert [call.args[0] for call in service.ListIngestJobOrigins.call_args_list] == [
        ingest_jobs_pb2.ListIngestJobOriginsRequest(ingest_job_rid="job"),
        ingest_jobs_pb2.ListIngestJobOriginsRequest(ingest_job_rid="job", page_token="next"),
    ]
    service.GetIngestJob.assert_not_called()

    job.status = ingest_jobs_pb2.INGEST_JOB_STATUS_COMPLETED
    job.origins.paths.append("updated")
    service.GetIngestJob.return_value = ingest_jobs_pb2.GetIngestJobResponse(ingest_job=job)
    assert result.refresh() is result
    assert result.origin_files == ("updated",)
    assert result.status is IngestionJobStatus.COMPLETED
    assert service.ListIngestJobOrigins.call_count == 2


@pytest.fixture
def searched_job(mock_clients) -> IngestionJob:
    """A search snapshot whose origin paths have not been read."""
    mock_clients.ingest_jobs.SearchIngestJobs.return_value = ingest_jobs_pb2.SearchIngestJobsResponse(
        ingest_jobs=[ingest_jobs_pb2.IngestJob(rid="job")]
    )
    (job,) = NominalClient(_clients=mock_clients).search_ingestion_jobs(workspace=WorkspaceSearchType.ALL)
    return job


def test_search_job_origin_read_retries_failed_pages_and_caches_empty_results(
    searched_job: IngestionJob, mock_clients, fake_rpc_error
) -> None:
    """A failed page leaves no partial cache; a successful empty listing is final until refresh."""
    service = mock_clients.ingest_jobs
    service.ListIngestJobOrigins.side_effect = [
        ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["partial"], next_page_token="next"),
        fake_rpc_error(grpc.StatusCode.UNAVAILABLE),
        ingest_jobs_pb2.ListIngestJobOriginsResponse(),
    ]

    with pytest.raises(NominalError):
        _ = searched_job.origin_files
    assert searched_job.origin_files == ()
    assert searched_job.origin_files == ()
    assert [call.args[0].page_token for call in service.ListIngestJobOrigins.call_args_list] == ["", "next", ""]


def test_job_equality_ignores_origin_files(searched_job: IngestionJob, mock_clients) -> None:
    """Comparing search and get snapshots ignores both unloaded and differing paths."""
    service = mock_clients.ingest_jobs
    job = ingest_jobs_pb2.IngestJob(rid="job")
    job.origins.paths.append("original")
    service.GetIngestJob.return_value = ingest_jobs_pb2.GetIngestJobResponse(ingest_job=job)
    fetched_job = NominalClient(_clients=mock_clients).get_ingestion_job("job")

    assert searched_job == fetched_job
    service.ListIngestJobOrigins.assert_not_called()

    service.ListIngestJobOrigins.return_value = ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["later"])
    assert searched_job.origin_files != fetched_job.origin_files
    assert searched_job == fetched_job
    service.ListIngestJobOrigins.assert_called_once()


def test_refresh_replaces_an_in_flight_search_origin_cache(searched_job: IngestionJob, mock_clients) -> None:
    """Completion of an older path read cannot overwrite a newer authoritative snapshot."""
    service = mock_clients.ingest_jobs
    job = ingest_jobs_pb2.IngestJob(rid="job")
    job.origins.paths.append("refreshed")
    service.GetIngestJob.return_value = ingest_jobs_pb2.GetIngestJobResponse(ingest_job=job)

    def refresh_before_page_arrives(_request):
        searched_job.refresh()
        return ingest_jobs_pb2.ListIngestJobOriginsResponse(paths=["earlier"])

    service.ListIngestJobOrigins.side_effect = refresh_before_page_arrives
    assert searched_job.origin_files == ("earlier",)
    assert searched_job.origin_files == ("refreshed",)
    service.ListIngestJobOrigins.assert_called_once()


def test_search_users_follows_pagination_cursors_and_ands_filters() -> None:
    """search_users accumulates users across pages, ANDing exact_match (an email match) with search_text."""
    clients = MagicMock()
    client = NominalClient(_clients=clients)
    clients.users.SearchUsers.side_effect = [
        users_pb2.SearchUsersResponse(
            users=[users_pb2.User(rid="ri.authn.user.a", display_name="A", email="a@example.com")],
            next_page_token="tok",
        ),
        users_pb2.SearchUsersResponse(
            users=[users_pb2.User(rid="ri.authn.user.b", display_name="B", email="b@example.com")],
        ),
    ]

    results = client.search_users(exact_match="example.com", search_text="a")

    assert results == [
        User(rid="ri.authn.user.a", display_name="A", email="a@example.com"),
        User(rid="ri.authn.user.b", display_name="B", email="b@example.com"),
    ]
    first_request, second_request = (call.args[0] for call in clients.users.SearchUsers.call_args_list)
    assert first_request.page_token == ""
    assert first_request.sort == users_pb2.UserSort(field=users_pb2.USER_SORT_FIELD_EMAIL, is_descending=False)
    assert first_request.query == users_pb2.SearchUsersQuery(
        **{
            "and": users_pb2.SearchUsersQueries(
                queries=[
                    users_pb2.SearchUsersQuery(exact_email="example.com"),
                    users_pb2.SearchUsersQuery(search_text="a"),
                ]
            )
        }
    )
    assert second_request.page_token == "tok"


def test_create_search_users_query_without_filters_sets_an_empty_and() -> None:
    """Without filters the query still sets its match-all `and` arm, since the service rejects an unset query."""
    query = create_search_users_query()

    assert query.WhichOneof("query") == "and"
    assert list(getattr(query, "and").queries) == []
