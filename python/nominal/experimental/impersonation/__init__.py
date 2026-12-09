from __future__ import annotations

import dataclasses
from collections.abc import Mapping

from nominal.core._clientsbunch import ON_BEHALF_OF_USER_RID_HEADER
from nominal.core._utils.networking import HeaderProvider
from nominal.core.client import NominalClient


@dataclasses.dataclass(frozen=True)
class _ImpersonationHeaders(HeaderProvider):
    """Read the original provider on each request and set the selected user once."""

    original: HeaderProvider | None
    user_rid: str

    def headers(self) -> Mapping[str, str]:
        current = self.original.headers() if self.original is not None else {}
        headers = {key: value for key, value in current.items() if key.lower() != ON_BEHALF_OF_USER_RID_HEADER.lower()}
        headers[ON_BEHALF_OF_USER_RID_HEADER] = self.user_rid
        return headers


def as_user(client: NominalClient, user_rid: str) -> NominalClient:
    """Return an experimental derived client for user impersonation.

    The returned client keeps the original client's transport and extra headers.
    Each service request uses ``user_rid`` in place of any previous on-behalf-of header.
    """
    original = client._clients.header_provider
    if isinstance(original, _ImpersonationHeaders):
        original = original.original
    header_provider = _ImpersonationHeaders(original, user_rid)
    return dataclasses.replace(client, _clients=client._clients.rebuild(header_provider=header_provider))
