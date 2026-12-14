from __future__ import annotations

from unittest.mock import MagicMock

from nominal.core._utils.pagination_tools import DEFAULT_PAGE_SIZE, search_ingest_jobs_paginated
from nominal.protos.ingestjobs.v1 import ingest_jobs_pb2


def test_search_ingest_jobs_paginated_walks_past_empty_pages() -> None:
    """An empty page can carry a cursor when the caller cannot read any of its jobs."""
    client = MagicMock()
    job = ingest_jobs_pb2.IngestJob(rid="job")
    client.SearchIngestJobs.side_effect = [
        ingest_jobs_pb2.SearchIngestJobsResponse(next_page_token="token-2"),
        ingest_jobs_pb2.SearchIngestJobsResponse(ingest_jobs=[job]),
    ]
    filter = ingest_jobs_pb2.IngestJobFilter(workspace_rid="workspace")
    assert list(search_ingest_jobs_paginated(client, filter)) == [job]

    first, second = (call.args[0] for call in client.SearchIngestJobs.call_args_list)
    assert first == ingest_jobs_pb2.SearchIngestJobsRequest(
        page_size=DEFAULT_PAGE_SIZE,
        filter=filter,
        sort=ingest_jobs_pb2.IngestJobSort(field=ingest_jobs_pb2.INGEST_JOB_SORT_FIELD_CREATE_TIME, descending=True),
    )
    first.page_token = "token-2"
    assert second == first
