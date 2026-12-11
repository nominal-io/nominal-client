"""End-to-end tests for the experimental HTTP/JSON transcoding shim against a live Nominal instance.

Each test drives a real gRPC-backed operation through with_http_shim and asserts it works over HTTP
(the workspace, registry, and containerized-extractor services), including impersonation composition.
Requires an instance whose transcoding routes are deployed; run opt-in like the rest of tests/e2e.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

import pytest
from google.protobuf import message_factory
from google.protobuf.message import Message

from nominal.core import NominalClient
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.exceptions import NominalError
from nominal.experimental import as_user
from nominal.experimental.http_transcoding import with_http_shim
from nominal.experimental.http_transcoding._transcode import _PATH_SEGMENT, _HttpRpc

# RPCs that only read, by name; every GET route is included as well.
_READ_RPC = re.compile(r"^(Get|List|Search|BatchGet|Count)(?!OrCreate)")
_MISSING_RID = "ri.test.main.resource.00000000-0000-0000-0000-000000000000"


@pytest.fixture(scope="session")
def http_client(grpc_client: NominalClient) -> NominalClient:
    """The e2e client with its gRPC services routed over HTTP transcoding."""
    return with_http_shim(grpc_client)


def test_workspace_resolution_over_http_matches_grpc(grpc_client: NominalClient, http_client: NominalClient) -> None:
    """Resolving the default workspace over the shim returns the same workspace as gRPC."""
    assert http_client.get_workspace().rid == grpc_client.get_workspace().rid


def test_search_container_images_over_http(http_client: NominalClient) -> None:
    """Searching container images works over the shim (registry service via transcoding)."""
    http_client.search_container_images()


def test_search_containerized_extractors_over_http(http_client: NominalClient) -> None:
    """Searching containerized extractors works over the shim."""
    http_client.search_containerized_extractors()


def test_impersonation_composes_with_shim(grpc_client: NominalClient) -> None:
    """The gateway accepts a shimmed call made on behalf of the token's own user."""
    me = grpc_client.get_user()
    impersonated = with_http_shim(as_user(grpc_client, me.rid))
    assert impersonated.get_workspace().rid == grpc_client.get_workspace().rid


def _request_naming_a_missing_resource(call: _HttpRpc) -> Message:
    """An otherwise empty request with each path field set, so the route resolves to a resource that is absent."""
    request = message_factory.GetMessageClass(call._method_desc.input_type)()
    rule = call._rules[0]
    for match in _PATH_SEGMENT.finditer(getattr(rule, rule.WhichOneof("pattern"))):
        *parents, leaf = match.group(1).split(".")
        holder = request
        for parent in parents:
            holder = getattr(holder, parent)
        is_text = holder.DESCRIPTOR.fields_by_name[leaf].type == holder.DESCRIPTOR.fields_by_name[leaf].TYPE_STRING
        setattr(holder, leaf, _MISSING_RID if is_text else 1)
    return request


def _outcome(call: Callable[[Message], Message], request: Message) -> str:
    """How the call ended: "OK", or the name of the SDK error it raised."""
    try:
        with translate_grpc_errors():
            call(request)
    except NominalError as e:
        return type(e).__name__
    return "OK"


def test_read_rpcs_answer_alike_over_grpc_and_http(grpc_client: NominalClient, http_client: NominalClient) -> None:
    """Every read RPC succeeds or raises the same SDK error over the shim as over gRPC, given the same request."""
    cases = []
    for field in dataclasses.fields(http_client._clients):
        stub = getattr(http_client._clients, field.name)
        for rpc, call in getattr(stub, "__dict__", {}).items():
            if isinstance(call, _HttpRpc) and (call._rules[0].WhichOneof("pattern") == "get" or _READ_RPC.match(rpc)):
                grpc_call = getattr(getattr(grpc_client._clients, field.name), rpc)
                cases.append((f"{field.name}.{rpc}", grpc_call, call, _request_naming_a_missing_resource(call)))

    def compare(case: tuple[str, Callable[[Message], Message], _HttpRpc, Message]) -> tuple[str, str, str]:
        name, grpc_call, http_call, request = case
        return name, _outcome(grpc_call, request), _outcome(http_call, request)

    with ThreadPoolExecutor(8) as pool:
        outcomes = list(pool.map(compare, cases))

    assert [outcome for outcome in outcomes if outcome[1] != outcome[2]] == []
