"""Unit tests for the with_http_shim client transform and gRPC-stub discovery."""

from __future__ import annotations

import pytest

from nominal.core.client import NominalClient
from nominal.experimental.grpc_hacks import _is_grpc_stub, with_http_shim

_BASE_URL = "https://api.example.test/api"

# gRPC-backed services the shim should rebind, and conjure/HTTP services it must leave alone. `upload`
# and `sql` carry streaming RPCs, and `skills` binds a nested path field.
_GRPC_SERVICES = ("workspace", "run", "registry", "containerized_extractor", "upload", "sql", "skills")
_CONJURE_SERVICES = ("ingest", "catalog")


@pytest.fixture
def offline_client() -> NominalClient:
    """A client built without any network I/O (channels connect lazily)."""
    return NominalClient.from_token("test-token", _BASE_URL)


def test_is_grpc_stub_distinguishes_grpc_from_conjure(offline_client: NominalClient) -> None:
    """_is_grpc_stub recognizes generated gRPC stubs and rejects conjure clients and plain values."""
    assert _is_grpc_stub(offline_client._clients.workspace) is True
    assert _is_grpc_stub(offline_client._clients.catalog) is False
    assert _is_grpc_stub("not a stub") is False


def test_with_http_shim_rebinds_every_grpc_service_and_leaves_conjure_untouched(offline_client: NominalClient) -> None:
    """with_http_shim rebinds all gRPC services while leaving conjure services as-is."""
    shimmed = with_http_shim(offline_client)
    for name in _GRPC_SERVICES:
        assert getattr(shimmed._clients, name) is not getattr(offline_client._clients, name)
    for name in _CONJURE_SERVICES:
        assert getattr(shimmed._clients, name) is getattr(offline_client._clients, name)


def test_with_http_shim_does_not_retry_the_clients_no_retry_methods(offline_client: NominalClient) -> None:
    """An RPC the gRPC channel never retries gets no HTTP retries either; its neighbors keep the policy."""
    skills = with_http_shim(offline_client)._clients.skills
    assert skills.UpdateSkill._session.get_adapter(_BASE_URL).max_retries.total == 0
    assert skills.GetSkill._session.get_adapter(_BASE_URL).max_retries.total > 0
