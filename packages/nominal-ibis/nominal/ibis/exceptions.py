from __future__ import annotations

from contextlib import contextmanager
from typing import Iterable, Iterator, Mapping, cast

import grpc
from conjure_python_client import ConjureHTTPError
from google.protobuf.message import DecodeError
from google.rpc import error_details_pb2, status_pb2
from ibis.common.exceptions import IbisError

from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.exceptions import NominalAuthenticationError, NominalError, NominalPermissionDeniedError


class NominalSqlError(IbisError):
    """A SQL service error, unsupported catalog type, or invalid query result.

    SQL diagnostics include the query ID when the server provides one. The original gRPC
    or SDK exception is available through ``__cause__``. Authentication and permission
    errors and failures without SQL details keep their standard SDK exception types.
    """


@contextmanager
def _translate_sql_errors() -> Iterator[None]:
    """Raise NominalSqlError for SQL failures with details from the server."""
    with translate_grpc_errors():
        try:
            yield
        except grpc.RpcError as error:
            message = _sql_error_message(error)
            if message is None:
                raise
            raise NominalSqlError(message) from error
        except (NominalAuthenticationError, NominalPermissionDeniedError):
            raise
        except NominalError as error:
            cause = error.__cause__
            if not isinstance(cause, ConjureHTTPError) or not cause.error_name.startswith(("Sql:", "NominalSqlV1:")):
                raise
            if not isinstance(cause.parameters, dict):
                raise NominalSqlError(str(cause)) from error
            reason = f"{cause.error_code}: {cause.error_name}" if cause.error_code else cause.error_name
            raise NominalSqlError(_sql_diagnostic(reason, cause.parameters)) from error


def _sql_diagnostic(reason: str, metadata: Mapping[str, str]) -> str:
    """Keep multiline diagnostics and query IDs readable across both transports."""
    lines = [reason]
    lines.extend(f"{name}: {text}" for name, text in sorted(metadata.items()))
    return "\n".join(lines)


def _sql_error_message(error: grpc.RpcError) -> str | None:
    """Return a SQL error message, or None to use the standard SDK error."""
    if error.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED):
        return None
    lines: list[str] = []
    metadata = error.trailing_metadata() or ()
    # The gRPC stubs don't type these (key, value) pairs correctly.
    for key, value in cast(Iterable[tuple[str, str | bytes]], metadata):
        if key != "grpc-status-details-bin" or not isinstance(value, bytes):
            continue
        try:
            status = status_pb2.Status.FromString(value)
        except DecodeError:
            # Keep the query error if its details can't be decoded.
            continue
        for detail in status.details:
            info = error_details_pb2.ErrorInfo()
            try:
                if not detail.Unpack(info):
                    continue
            except DecodeError:
                continue
            # Some SQL errors still use the "sql" domain.
            if info.domain not in ("sql", "nominal.sql.v1"):
                continue
            lines.append(_sql_diagnostic(f"{info.domain}/{info.reason}", info.metadata))
    if not lines:
        return None
    return "\n".join([f"{error.code()}: {error.details()}", *lines])
