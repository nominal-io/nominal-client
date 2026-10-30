"""Tests for the Migrator base class copy_from logging behavior (MDEV-86)."""

from __future__ import annotations

import concurrent.futures
import logging
import threading
from dataclasses import dataclass
from unittest.mock import MagicMock

import pytest

from nominal.experimental.migration.migration_state import MigrationState
from nominal.experimental.migration.migrator.base import Migrator, ResourceCopyOptions
from nominal.experimental.migration.migrator.context import MigrationContext
from nominal.experimental.migration.migrator.dataset_migrator import DatasetCopyOptions, DatasetMigrator
from nominal.experimental.migration.resource_type import ResourceType


@dataclass
class _FakeResource:
    rid: str
    name: str


@dataclass(frozen=True)
class _FakeCopyOptions(ResourceCopyOptions):
    pass


class _FakeMigrator(Migrator["_FakeResource", "_FakeCopyOptions"]):
    """Concrete migrator for testing."""

    @property
    def resource_type(self) -> ResourceType:
        return ResourceType.ASSET

    def default_copy_options(self) -> _FakeCopyOptions:
        return _FakeCopyOptions()

    def _get_existing_destination_resource(self, destination_client: MagicMock, mapped_rid: str) -> _FakeResource:
        return _FakeResource(rid=mapped_rid, name="MyAsset")

    def _copy_from_impl(self, source: _FakeResource, options: _FakeCopyOptions) -> _FakeResource:
        existing = self.get_existing_destination_resource(source)
        if existing is not None:
            return _FakeResource(rid=existing.rid, name=source.name)
        new = _FakeResource(rid=f"new-{source.rid}", name=source.name)
        self.ctx.migration_state.record_mapping(self.resource_type, source.rid, new.rid)
        return new

    def _get_resource_name(self, resource: _FakeResource) -> str:
        return resource.name


class _SingleflightFakeMigrator(_FakeMigrator):
    def __init__(
        self,
        ctx: MigrationContext,
        *,
        started: threading.Event | None = None,
        release: threading.Event | None = None,
        fail_once: threading.Event | None = None,
    ) -> None:
        super().__init__(ctx)
        self.started = started
        self.release = release
        self.fail_once = fail_once
        self.copy_count = 0
        self._copy_lock = threading.Lock()

    def use_singleflight(self) -> bool:
        return True

    def _copy_from_impl(self, source: _FakeResource, options: _FakeCopyOptions) -> _FakeResource:
        with self._copy_lock:
            self.copy_count += 1
        if self.started is not None:
            self.started.set()
        if self.release is not None:
            self.release.wait(timeout=5)
        if self.fail_once is not None and self.fail_once.is_set():
            self.fail_once.clear()
            raise RuntimeError("boom")
        return super()._copy_from_impl(source, options)


def _make_context(*, dry_run: bool = False) -> MigrationContext:
    mock_client = MagicMock()
    mock_client._clients.workspace_rid = "ws-rid"
    mock_workspace = MagicMock()
    mock_workspace.rid = "ws-rid"
    mock_client.get_workspace.return_value = mock_workspace
    return MigrationContext(destination_client=mock_client, migration_state=MigrationState(), dry_run=dry_run)


class _TrackingFakeMigrator(_FakeMigrator):
    """FakeMigrator that counts destination fetches."""

    def __init__(self, ctx: MigrationContext) -> None:
        super().__init__(ctx)
        self.destination_fetch_count = 0

    def _get_existing_destination_resource(self, destination_client: MagicMock, mapped_rid: str) -> _FakeResource:
        self.destination_fetch_count += 1
        return super()._get_existing_destination_resource(destination_client, mapped_rid)


def test_copy_logs_resolved_destination_workspace(caplog: pytest.LogCaptureFixture) -> None:
    """Log the selected client's workspace without fetching an already configured RID."""
    client = MagicMock()
    client._clients.workspace_rid = "pinned-rid"
    ctx = _make_context()
    ctx.destination_client_resolver = lambda source: client

    with caplog.at_level(logging.DEBUG):
        _FakeMigrator(ctx).copy_from(_FakeResource(rid="src-1", name="MyAsset"))

    client.get_workspace.assert_not_called()
    assert any(getattr(record, "destination_client_workspace", None) == "pinned-rid" for record in caplog.records)


def test_unpinned_copy_still_requires_workspace_rid() -> None:
    """Singleflight rejects an unpinned destination without a workspace lookup for logging."""
    client = MagicMock()
    client._clients.workspace_rid = None
    ctx = MigrationContext(destination_client=client, migration_state=MigrationState())

    with pytest.raises(ValueError, match="workspace RID is required for singleflight"):
        _FakeMigrator(ctx).copy_from(_FakeResource(rid="src-1", name="MyAsset"))

    client.get_workspace.assert_not_called()


def test_dataset_copy_does_not_fetch_destination_workspace() -> None:
    """Creating a dataset on a pinned destination makes no workspace request for log metadata."""
    client = MagicMock()
    client._clients.workspace_rid = "pinned-rid"
    client.create_dataset.return_value = MagicMock(rid="new-ds")
    source = MagicMock(rid="src-ds", description=None, properties={}, labels=[], bounds=None)
    ctx = MigrationContext(destination_client=client, migration_state=MigrationState())

    result = DatasetMigrator(ctx).copy_from(source, DatasetCopyOptions())

    assert result.rid == "new-ds"
    client.create_dataset.assert_called_once()
    client.get_workspace.assert_not_called()


def test_copy_from_logs_new_created_for_new_resource(caplog: pytest.LogCaptureFixture) -> None:
    """When a resource is newly created, 'New * created' should be logged."""
    ctx = _make_context()
    migrator = _FakeMigrator(ctx)
    source = _FakeResource(rid="src-1", name="MyAsset")

    with caplog.at_level(logging.DEBUG):
        migrator.copy_from(source)

    assert any("New asset created" in record.message for record in caplog.records)


def test_copy_from_logs_found_for_already_mapped_resource(caplog: pytest.LogCaptureFixture) -> None:
    """When a resource was already migrated (mapped), 'Found' should be logged instead of 'New * created'."""
    ctx = _make_context()
    # Pre-populate migration state to simulate a previously migrated resource
    ctx.migration_state.record_mapping(ResourceType.ASSET, "src-1", "existing-rid")
    migrator = _FakeMigrator(ctx)
    source = _FakeResource(rid="src-1", name="MyAsset")

    with caplog.at_level(logging.DEBUG):
        migrator.copy_from(source)

    assert not any("New asset created" in record.message for record in caplog.records)
    assert any("Found asset" in record.message for record in caplog.records)


def _observe_singleflight_waiter(ctx: MigrationContext, monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Signal when the second caller waits on the owner's result, rather than merely starting a thread."""
    future = next(iter(ctx._singleflight_futures.values()))
    original_result = future.result
    waiting = threading.Event()

    def result(timeout: float | None = None) -> _FakeResource:
        waiting.set()
        return original_result(timeout=timeout)

    monkeypatch.setattr(future, "result", result)
    return waiting


def test_copy_from_singleflight_deduplicates_concurrent_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent callers share one in-flight migration."""
    ctx = _make_context()
    source = _FakeResource(rid="src-1", name="MyAsset")
    started = threading.Event()
    release = threading.Event()
    migrator = _SingleflightFakeMigrator(ctx, started=started, release=release)

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(migrator.copy_from, source)
        assert started.wait(timeout=5)
        waiting = _observe_singleflight_waiter(ctx, monkeypatch)
        future_b = executor.submit(migrator.copy_from, source)
        assert waiting.wait(timeout=5)
        release.set()
        result_a = future_a.result(timeout=5)
        result_b = future_b.result(timeout=5)

    assert result_a.rid == "new-src-1"
    assert result_b.rid == "new-src-1"
    assert migrator.copy_count == 1
    assert ctx.migration_state.get_mapped_rid(ResourceType.ASSET, "src-1") == "new-src-1"


def test_copy_from_singleflight_retries_after_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both waiters see the failure and a later call can retry."""
    ctx = _make_context()
    source = _FakeResource(rid="src-1", name="MyAsset")
    started = threading.Event()
    release = threading.Event()
    fail_once = threading.Event()
    fail_once.set()
    migrator = _SingleflightFakeMigrator(ctx, started=started, release=release, fail_once=fail_once)

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(migrator.copy_from, source)
        assert started.wait(timeout=5)
        waiting = _observe_singleflight_waiter(ctx, monkeypatch)
        future_b = executor.submit(migrator.copy_from, source)
        assert waiting.wait(timeout=5)
        release.set()
        with pytest.raises(RuntimeError, match="boom"):
            future_a.result(timeout=5)
        with pytest.raises(RuntimeError, match="boom"):
            future_b.result(timeout=5)

    release = threading.Event()
    retry_migrator = _SingleflightFakeMigrator(ctx, release=release)
    release.set()
    result = retry_migrator.copy_from(source)

    assert result.rid == "new-src-1"
    assert retry_migrator.copy_count == 1
    assert ctx.migration_state.get_mapped_rid(ResourceType.ASSET, "src-1") == "new-src-1"


def test_copy_from_singleflight_propagates_base_exception_to_waiters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Base exceptions reach both the owner and its waiting caller."""
    ctx = _make_context()
    source = _FakeResource(rid="src-1", name="MyAsset")
    started = threading.Event()
    release = threading.Event()

    class _KeyboardInterruptMigrator(_SingleflightFakeMigrator):
        def _copy_from_impl(self, source: _FakeResource, options: _FakeCopyOptions) -> _FakeResource:
            if self.started is not None:
                self.started.set()
            if self.release is not None:
                self.release.wait(timeout=5)
            raise KeyboardInterrupt("stop")

    migrator = _KeyboardInterruptMigrator(ctx, started=started, release=release)

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(migrator.copy_from, source)
        assert started.wait(timeout=5)
        waiting = _observe_singleflight_waiter(ctx, monkeypatch)
        future_b = executor.submit(migrator.copy_from, source)
        assert waiting.wait(timeout=5)
        release.set()
        with pytest.raises(KeyboardInterrupt, match="stop"):
            future_a.result(timeout=5)
        with pytest.raises(KeyboardInterrupt, match="stop"):
            future_b.result(timeout=5)


# ---------------------------------------------------------------------------
# Dry-run behavior
# ---------------------------------------------------------------------------


def test_dry_run_skips_destination_fetch_for_prior_mapping() -> None:
    """In dry_run, already-mapped resources must not hit the destination API."""
    ctx = _make_context(dry_run=True)
    ctx.migration_state.record_mapping(ResourceType.ASSET, "src-1", "dest-1")
    migrator = _TrackingFakeMigrator(ctx)
    source = _FakeResource(rid="src-1", name="MyAsset")
    migrator.copy_from(source)
    assert migrator.destination_fetch_count == 0


def test_dry_run_preserves_real_prior_mapping() -> None:
    """In dry_run, a real prior mapping must not be overwritten with a stand-in placeholder."""
    ctx = _make_context(dry_run=True)
    ctx.migration_state.record_mapping(ResourceType.ASSET, "src-1", "dest-1")
    migrator = _TrackingFakeMigrator(ctx)
    source = _FakeResource(rid="src-1", name="MyAsset")
    migrator.copy_from(source)
    assert ctx.migration_state.get_mapped_rid(ResourceType.ASSET, "src-1") == "dest-1"


def test_dry_run_placeholder_returns_none_from_get_existing() -> None:
    """A placeholder mapping (src→src) in dry_run should make get_existing return None so
    the resource falls through to the 'would create' log path.
    """
    ctx = _make_context(dry_run=True)
    ctx.migration_state.record_mapping(ResourceType.ASSET, "src-1", "src-1")
    migrator = _TrackingFakeMigrator(ctx)
    source = _FakeResource(rid="src-1", name="MyAsset")
    result = migrator.get_existing_destination_resource(source)
    assert result is None
    assert migrator.destination_fetch_count == 0
