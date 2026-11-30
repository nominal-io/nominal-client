"""Shared fixtures for migration e2e tests.

Connection setup
----------------
Migration tests require two Nominal clients:
- ``source_client``: the environment to migrate *from* (e.g. production).
  Configured via ``--source-profile`` or ``--source-auth-token`` + ``--source-base-url``.
- ``dest_client``: the environment to migrate *to* (e.g. staging).
  Configured via ``--dest-profile`` or ``--dest-auth-token`` + ``--dest-base-url``.
  Falls back to the global ``--profile`` / ``--auth-token`` + ``--base-url`` options for
  backwards compatibility.

Teardown helpers
----------------
``register_cleanup`` — a function-scoped fixture that schedules a callable for execution
after each test, even on failure. Pass any no-arg callable (typically ``obj.archive``) to
register it::

    register_cleanup(obj.archive)

See https://docs.pytest.org/en/stable/reference/reference.html#request for details on the
underlying pytest ``request`` fixture.
"""

from __future__ import annotations

from io import BytesIO
from typing import Callable
from uuid import uuid4

import pytest

from nominal.core import NominalClient
from nominal.core.dataset import Dataset
from nominal.experimental.migration.migration_state import MigrationState
from nominal.experimental.migration.migrator.context import MigrationContext
from tests.e2e import POLL_INTERVAL
from tests.e2e.credentials import with_temporary_api_key

RegisterCleanup = Callable[[Callable[[], None]], None]


def pytest_addoption(parser):
    """Register source and destination environment CLI options."""
    parser.addoption("--source-profile", default=None, help="Source Nominal profile name (e.g. production)")
    parser.addoption("--source-auth-token", default=None, help="Source auth token (used with --source-base-url)")
    parser.addoption(
        "--source-base-url", default="https://api.gov.nominal.io/api", help="Source base URL (default: production)"
    )
    parser.addoption("--dest-profile", default=None, help="Destination Nominal profile name (e.g. staging)")
    parser.addoption("--dest-auth-token", default=None, help="Destination auth token (used with --dest-base-url)")
    parser.addoption(
        "--dest-base-url",
        default="https://api-staging.gov.nominal.io/api",
        help="Destination base URL (default: staging)",
    )
    parser.addoption(
        "--impersonation-source-user-rid",
        default=None,
        help="Source user RID override for the impersonation e2e test. Defaults to the source client's "
        "own user, which is the creator of the test's source resources — only override with a RID that "
        "matches the source token's user, otherwise every mapping lookup misses.",
    )
    parser.addoption(
        "--impersonation-dest-user-rid",
        default=None,
        help="Destination user RID to impersonate in impersonation e2e test",
    )
    parser.addoption(
        "--fail-on-skip",
        action="store_true",
        default=False,
        help="Treat skipped migration e2e tests as failures so missing prerequisites (e.g. impersonation "
        "user RIDs) surface as red CI instead of silently shrinking coverage.",
    )


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """With --fail-on-skip, convert skipped outcomes in this suite into failures.

    Expected failures are exempt: pytest reports xfail as a skipped outcome (with `wasxfail`
    set), but an xfail marker is a deliberate, visible expectation — not a silent gap.
    """
    outcome = yield
    report = outcome.get_result()
    if report.skipped and not hasattr(report, "wasxfail") and item.config.getoption("--fail-on-skip"):
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else str(report.longrepr)
        report.outcome = "failed"
        report.longrepr = (
            f"Skipped, but --fail-on-skip is set for the migration e2e suite: {reason}\n"
            "Provide the missing prerequisite (or drop --fail-on-skip for local runs)."
        )


@pytest.fixture(scope="session")
def source_client(pytestconfig, request: pytest.FixtureRequest) -> NominalClient:
    """Build a NominalClient for the migration source environment (e.g. production)."""
    profile = pytestconfig.getoption("source_profile")
    if profile is not None:
        print(f"Using source NominalClient.from_profile({profile!r})")
        return with_temporary_api_key(lambda: NominalClient.from_profile(profile), request)
    auth_token = pytestconfig.getoption("source_auth_token")
    if auth_token is None:
        raise pytest.UsageError(
            "Either --source-profile or --source-auth-token must be provided for migration source environment"
        )
    base_url = pytestconfig.getoption("source_base_url")
    print(f"Using source NominalClient.create(base_url={base_url!r})")
    return with_temporary_api_key(lambda: NominalClient.create(base_url=base_url, token=auth_token), request)


@pytest.fixture(scope="session")
def dest_client(pytestconfig, request: pytest.FixtureRequest) -> NominalClient:
    """Build a NominalClient for the migration destination environment (e.g. staging).

    ``--dest-profile`` takes precedence; falls back to the global ``--profile`` for
    backwards compatibility with existing invocations.
    """
    profile = pytestconfig.getoption("dest_profile") or pytestconfig.getoption("profile")
    if profile is not None:
        print(f"Using dest NominalClient.from_profile({profile!r})")
        return with_temporary_api_key(lambda: NominalClient.from_profile(profile), request)
    auth_token = pytestconfig.getoption("dest_auth_token") or pytestconfig.getoption("auth_token")
    if auth_token is None:
        raise pytest.UsageError(
            "Either --dest-profile or --dest-auth-token must be provided for migration destination environment"
        )
    base_url = pytestconfig.getoption("dest_base_url") or pytestconfig.getoption("base_url")
    print(f"Using dest NominalClient.create(base_url={base_url!r})")
    return with_temporary_api_key(lambda: NominalClient.create(base_url=base_url, token=auth_token), request)


@pytest.fixture
def register_cleanup(request) -> RegisterCleanup:
    """Schedule a callable to run after the current test, even on failure.

    Usage::

        register_cleanup(obj.archive)
    """

    def _register(fn: Callable[[], None]) -> None:
        request.addfinalizer(fn)

    return _register


@pytest.fixture
def migration_ctx(dest_client: NominalClient) -> MigrationContext:
    """A fresh MigrationContext with an empty MigrationState for each test."""
    return MigrationContext(
        destination_client=dest_client,
        migration_state=MigrationState(rid_mapping={}),
    )


@pytest.fixture
def ingested_source_dataset(
    source_client: NominalClient, csv_data: bytes, register_cleanup: RegisterCleanup
) -> Dataset:
    """A dataset on the source client, fully ingested from csv_data."""
    ds = source_client.create_dataset(f"migration-e2e-source-{uuid4().hex[:8]}")
    register_cleanup(ds.archive)
    ds.add_from_io(BytesIO(csv_data), "timestamp", "iso_8601").poll_until_ingestion_completed(interval=POLL_INTERVAL)
    return ds
