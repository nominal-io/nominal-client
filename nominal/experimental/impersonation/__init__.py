from __future__ import annotations

import dataclasses

from nominal.core._clientsbunch import ON_BEHALF_OF_USER_RID_HEADER
from nominal.core._utils.networking import StaticHeaderProvider
from nominal.core.client import NominalClient


def as_user(client: NominalClient, user_rid: str) -> NominalClient:
    """Return an experimental derived client for user impersonation.

    The returned client injects the on-behalf-of header for all service requests.
    """
    header_provider = StaticHeaderProvider({ON_BEHALF_OF_USER_RID_HEADER: user_rid})
    return dataclasses.replace(client, _clients=client._clients.rebuild(header_provider=header_provider))
