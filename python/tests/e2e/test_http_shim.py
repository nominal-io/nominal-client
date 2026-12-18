"""Exercise the opt-in HTTP transport through public SDK operations on staging."""

from __future__ import annotations

from nominal.core import NominalClient
from nominal.experimental import as_user
from nominal.experimental.http_transcoding import with_http_shim


def test_workspace_over_http(client: NominalClient) -> None:
    """Both transports resolve the same workspace, including when acting as the token's own user."""
    workspace = client.get_workspace().rid
    assert with_http_shim(client).get_workspace().rid == workspace
    impersonated = as_user(client, client.get_user().rid)
    assert with_http_shim(impersonated).get_workspace().rid == workspace


def test_extractor_searches_over_http(client: NominalClient) -> None:
    """The registry and extractor gateways accept SDK search requests."""
    shimmed = with_http_shim(client)
    shimmed.search_container_images()
    shimmed.search_containerized_extractors()
