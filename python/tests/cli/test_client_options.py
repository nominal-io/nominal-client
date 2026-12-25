"""Unit tests for the client_options CLI decorator."""

from __future__ import annotations

import click
import pytest
from click.testing import CliRunner

from nominal.cli.util.global_decorators import client_options
from nominal.core.client import NominalClient
from nominal.experimental.http_transcoding._transcode import _HttpRpc


@pytest.mark.parametrize(("args", "shimmed"), [([], False), (["--http-transcoding"], True)])
def test_http_transcoding_flag_routes_the_injected_client_over_http(
    monkeypatch: pytest.MonkeyPatch, args: list[str], shimmed: bool
) -> None:
    """--http-transcoding injects a client with the HTTP shim applied; without it the client keeps gRPC."""
    profile_client = NominalClient.from_token(
        "test-token", "https://api.example.test/api", workspace_rid="ri.workspace.main.workspace.test"
    )
    monkeypatch.setattr(NominalClient, "from_profile", lambda profile, **kwargs: profile_client)
    injected: list[NominalClient] = []

    @click.command()
    @client_options
    def command(client: NominalClient) -> None:
        injected.append(client)

    result = CliRunner().invoke(command, ["--profile", "test", *args])

    assert result.exception is None
    assert isinstance(injected[0]._clients.workspace.GetWorkspace, _HttpRpc) is shimmed
