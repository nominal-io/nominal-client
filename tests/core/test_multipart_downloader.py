from __future__ import annotations

import gzip
import io
import time
from pathlib import Path
from typing import Iterator, Sequence, cast
from unittest.mock import MagicMock, patch

import pytest
import requests
from urllib3.response import HTTPResponse

from nominal.core._utils.multipart_downloader import (
    DownloadItem,
    MultipartFileDownloader,
    PresignedURLProvider,
    _DataChunkBounds,
    _PlannedDownload,
)
from nominal.exceptions import NominalDownloadRangeError, NominalError


def _provider() -> PresignedURLProvider:
    return PresignedURLProvider(fetch_fn=lambda: "https://example.com/file", ttl_secs=60.0, skew_secs=0.0)


@pytest.fixture
def downloader() -> MultipartFileDownloader:
    return MultipartFileDownloader(
        max_workers=1,
        timeout=30.0,
        max_part_retries=3,
        _session=MagicMock(spec=["head", "get", "close"]),
        _pool=MagicMock(spec=["submit", "shutdown"]),
    )


@pytest.fixture
def mock_downloader(downloader: MultipartFileDownloader) -> MagicMock:
    """The downloader's session cast to MagicMock, for configuring HTTP responses in _fetch_range_bytes tests."""
    return cast(MagicMock, downloader._session)


def test_presigned_url_provider_caches_until_invalidated() -> None:
    """URL is reused across calls until invalidate() is called, then a fresh URL is fetched."""
    calls = 0

    def fetch() -> str:
        nonlocal calls
        calls += 1
        return f"https://example.com/file/{calls}"

    provider = PresignedURLProvider(fetch_fn=fetch, ttl_secs=60.0, skew_secs=0.0)

    assert provider.get_url() == "https://example.com/file/1"
    assert provider.get_url() == "https://example.com/file/1"

    provider.invalidate()

    assert provider.get_url() == "https://example.com/file/2"
    assert calls == 2


def test_seeded_url_can_expire_before_its_first_use() -> None:
    """Time spent listing other origin pages counts toward the first URL's refresh deadline."""
    fetch = MagicMock(return_value="fresh")
    provider = PresignedURLProvider(fetch_fn=fetch, ttl_secs=60.0, skew_secs=15.0, cached_url="initial")
    with patch("nominal.core._utils.multipart_downloader.time.monotonic", return_value=time.monotonic() + 46):
        assert provider.get_url() == "fresh"
        assert provider.get_url() == "fresh"
    fetch.assert_called_once_with()


def test_planned_download_ranges_partial_final_chunk(tmp_path: Path) -> None:
    """A file size that is not a multiple of part_size produces a shorter final chunk."""
    plan = _PlannedDownload(
        item=DownloadItem(provider=_provider(), destination=tmp_path / "file.bin", part_size=5),
        total_size=12,
        etag="etag",
    )

    assert list(plan.ranges()) == [
        _DataChunkBounds(index=0, start_bytes=0, end_bytes=4),
        _DataChunkBounds(index=1, start_bytes=5, end_bytes=9),
        _DataChunkBounds(index=2, start_bytes=10, end_bytes=11),
    ]


def test_planned_download_ranges_exact_multiple_fit(tmp_path: Path) -> None:
    """A file size that is an exact multiple of part_size produces no partial final chunk."""
    plan = _PlannedDownload(
        item=DownloadItem(provider=_provider(), destination=tmp_path / "file.bin", part_size=5),
        total_size=10,
        etag="etag",
    )

    assert list(plan.ranges()) == [
        _DataChunkBounds(index=0, start_bytes=0, end_bytes=4),
        _DataChunkBounds(index=1, start_bytes=5, end_bytes=9),
    ]


def test_download_file_returns_path_on_success(tmp_path: Path, downloader: MultipartFileDownloader) -> None:
    """download_file returns the destination path and the preallocated file exists on success."""
    item = DownloadItem(provider=_provider(), destination=tmp_path / "ok.bin", part_size=4)

    with (
        patch.object(downloader, "_plan_item", lambda item: _PlannedDownload(item=item, total_size=4, etag=None)),
        patch.object(downloader, "_run_downloads", lambda plans, *, collect_errors: {}),
    ):
        result = downloader.download_file(item)

    assert result == item.destination
    assert result.exists()


def test_download_file_raises_on_execution_failure(tmp_path: Path, downloader: MultipartFileDownloader) -> None:
    """download_file raises the captured exception and cleans up the destination on failure."""
    item = DownloadItem(provider=_provider(), destination=tmp_path / "failed.bin", part_size=4)
    error = RuntimeError("download failed")

    with (
        patch.object(downloader, "_plan_item", lambda item: _PlannedDownload(item=item, total_size=4, etag=None)),
        patch.object(downloader, "_run_downloads", lambda plans, *, collect_errors: {item.destination: error}),
        pytest.raises(RuntimeError, match="download failed"),
    ):
        downloader.download_file(item)
    assert not item.destination.exists()


def test_download_files_execution_failure_excluded_from_succeeded(
    tmp_path: Path, downloader: MultipartFileDownloader
) -> None:
    """Execution failure is reported in failed, excluded from succeeded, and its file is cleaned up."""
    succeeded_item = DownloadItem(provider=_provider(), destination=tmp_path / "ok.bin", part_size=4)
    failed_item = DownloadItem(provider=_provider(), destination=tmp_path / "failed.bin", part_size=4)
    error = RuntimeError("download failed")

    def _make_plan(item: DownloadItem) -> _PlannedDownload:
        return _PlannedDownload(item=item, total_size=4, etag=None)

    def _exec_downloads(plans: Sequence[_PlannedDownload], *, collect_errors: bool) -> dict[Path, Exception]:
        assert collect_errors is True
        assert [p.item.destination for p in plans] == [succeeded_item.destination, failed_item.destination]
        return {failed_item.destination: error}

    with (
        patch.object(downloader, "_plan_item", _make_plan),
        patch.object(downloader, "_run_downloads", _exec_downloads),
    ):
        results = downloader.download_files([succeeded_item, failed_item])

    assert list(results.succeeded) == [succeeded_item.destination]
    assert results.failed == {failed_item.destination: error}
    assert succeeded_item.destination.exists()
    assert not failed_item.destination.exists()


def test_download_files_planning_failure_excluded_from_succeeded(
    tmp_path: Path, downloader: MultipartFileDownloader
) -> None:
    """Planning failure is reported in failed, excluded from succeeded, and no file is created."""
    item = DownloadItem(provider=_provider(), destination=tmp_path / "file.bin", part_size=4)
    error = RuntimeError("head request failed")

    def _failing_plan(_: DownloadItem) -> _PlannedDownload:
        raise error

    with patch.object(downloader, "_plan_item", _failing_plan):
        results = downloader.download_files([item])

    assert list(results.succeeded) == []
    assert results.failed == {item.destination: error}
    assert not item.destination.exists()


# ---- _write_part tests ----


def test_write_part_raises_on_short_write(tmp_path: Path) -> None:
    """_write_part raises OSError when the OS reports fewer bytes written than supplied."""
    path = tmp_path / "file.bin"
    path.write_bytes(b"\x00" * 5)
    data = b"hello"

    mock_fh = MagicMock()
    mock_fh.__enter__ = lambda s: mock_fh
    mock_fh.__exit__ = MagicMock(return_value=False)
    mock_fh.write.return_value = 3  # only 3 of 5 bytes written

    with (
        patch.object(Path, "open", return_value=mock_fh),
        pytest.raises(OSError, match=r"Short write to .* at offset 0: wrote 3/5 bytes"),
    ):
        MultipartFileDownloader._write_part(path, 0, len(data) - 1, [data])


# ---- _fetch_range_bytes tests ----


def _mock_response(
    status_code: int = 206,
    headers: dict[str, str] | None = None,
    content: bytes = b"",
) -> MagicMock:
    """Build a minimal fake requests.Response for _fetch_range_bytes tests."""
    r = MagicMock()
    r.__enter__.return_value = r
    r.status_code = status_code
    r.ok = 200 <= status_code < 300
    r.headers = headers or {}
    r.raw.stream.return_value = [content] if content else []
    if not r.ok:
        err = requests.HTTPError(response=r)
        r.raise_for_status.side_effect = err
    return r


def test_fetch_range_bytes_raises_on_etag_mismatch(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """An ETag mismatch across parts raises RuntimeError after exhausting all retries."""
    mock_downloader.get.return_value = _mock_response(206, headers={"ETag": "new-etag"}, content=b"data")

    with pytest.raises(RuntimeError, match="ETag mismatch"):
        downloader._fetch_range_bytes(_provider(), 0, 3, "original-etag", tmp_path / "file.bin")

    assert mock_downloader.get.call_count == downloader.max_part_retries


def test_fetch_range_bytes_retries_exhausted_on_connection_error(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """A persistent connection error exhausts all retries and re-raises the last exception."""
    mock_downloader.get.side_effect = ConnectionError("timed out")

    with pytest.raises(ConnectionError, match="timed out"):
        downloader._fetch_range_bytes(_provider(), 0, 3, None, tmp_path / "file.bin")

    assert mock_downloader.get.call_count == downloader.max_part_retries


def test_fetch_range_bytes_stops_retrying_on_permanent_4xx(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """A non-expiry 4xx response (e.g. 404) stops retrying immediately."""
    mock_downloader.get.return_value = _mock_response(404)

    with pytest.raises(requests.HTTPError):
        downloader._fetch_range_bytes(_provider(), 0, 3, None, tmp_path / "file.bin")

    assert mock_downloader.get.call_count == 1


def test_fetch_range_bytes_invalidates_url_on_expired_response(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """A 403 response causes the provider URL to be invalidated and the request retried."""
    dest = tmp_path / "file.bin"
    dest.write_bytes(b"\x00\x00\x00\x00")

    mock_downloader.get.side_effect = [_mock_response(403), _mock_response(206, content=b"data")]

    provider = _provider()
    with patch.object(provider, "invalidate", wraps=provider.invalidate) as mock_invalidate:
        downloader._fetch_range_bytes(provider, 0, 3, None, dest)

    mock_invalidate.assert_called_once()
    assert mock_downloader.get.call_count == 2


def test_fetch_range_bytes_stops_at_once_when_the_server_ignores_range(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """A whole-object reply to a part is refused after one attempt, without reading or writing all of it."""
    dest = tmp_path / "file.bin"
    dest.write_bytes(b"\x00" * 8)
    served: list[bytes] = []

    def whole_object(_chunk_size: int, *, decode_content: bool) -> Iterator[bytes]:
        for chunk in (b"abcd", b"efgh", b"ijkl"):
            served.append(chunk)
            yield chunk

    response = _mock_response(200)
    response.raw.stream.side_effect = whole_object
    mock_downloader.get.return_value = response

    with pytest.raises(NominalDownloadRangeError, match="may not support ranged downloads") as exc_info:
        downloader._fetch_range_bytes(_provider(), 4, 7, None, dest)

    assert mock_downloader.get.call_count == 1
    assert isinstance(exc_info.value, NominalError)
    assert served == [b"abcd", b"efgh"]
    assert dest.read_bytes() == b"\x00" * 8


def test_fetch_range_bytes_retries_a_truncated_body(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock
) -> None:
    """A short body may be transient, so it is retried, and never written at the part's offset."""
    dest = tmp_path / "file.bin"
    dest.write_bytes(b"\x00" * 8)
    mock_downloader.get.return_value = _mock_response(206, content=b"ef")

    with pytest.raises(RuntimeError, match="Expected 4 bytes for range 4-7, got 2"):
        downloader._fetch_range_bytes(_provider(), 4, 7, None, dest)

    assert mock_downloader.get.call_count == downloader.max_part_retries
    assert dest.read_bytes() == b"\x00" * 8


@pytest.mark.parametrize(
    "status,start,end,body,expected",
    [
        (200, 0, 3, b"data", b"data"),
        (206, 3, 3, b"d", b"\x00\x00\x00d"),
    ],
)
def test_fetch_range_bytes_accepts_complete_body_and_short_final_part(
    tmp_path: Path,
    downloader: MultipartFileDownloader,
    mock_downloader: MagicMock,
    status: int,
    start: int,
    end: int,
    body: bytes,
    expected: bytes,
) -> None:
    """Length validation accepts a full-file 200 response and a shorter final byte range."""
    dest = tmp_path / "file.bin"
    dest.write_bytes(b"\x00" * 4)
    mock_downloader.get.return_value = _mock_response(status, content=body)

    downloader._fetch_range_bytes(_provider(), start, end, None, dest)

    assert dest.read_bytes() == expected
    assert mock_downloader.get.call_count == 1


@pytest.mark.parametrize("split", [False, True], ids=["single-part", "multiple-parts"])
def test_encoded_download_preserves_stored_bytes(
    tmp_path: Path, downloader: MultipartFileDownloader, mock_downloader: MagicMock, split: bool
) -> None:
    """Ranges count encoded bytes; gzip responses must be assembled without per-part decompression."""
    stored = gzip.compress(b"readings\n" * 1024)
    destination = tmp_path / "readings.gz"
    destination.write_bytes(b"\x00" * len(stored))
    part_size = len(stored) // 2 if split else len(stored)
    ranges = [(start, min(start + part_size, len(stored))) for start in range(0, len(stored), part_size)]
    responses = []
    for start, stop in ranges:
        response = requests.Response()
        response.status_code = 206
        response.headers["Content-Encoding"] = "gzip"
        response.headers["Content-Length"] = str(stop - start)
        response.raw = HTTPResponse(
            body=io.BytesIO(stored[start:stop]),
            headers=response.headers,
            preload_content=False,
        )
        responses.append(response)
    mock_downloader.get.side_effect = responses

    for start, stop in ranges:
        downloader._fetch_range_bytes(_provider(), start, stop - 1, None, destination)

    assert destination.read_bytes() == stored
    assert mock_downloader.get.call_count == len(ranges)
