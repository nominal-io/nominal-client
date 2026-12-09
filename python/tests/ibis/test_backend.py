from __future__ import annotations

import io
import json
from typing import Callable, Iterator
from unittest.mock import MagicMock

import grpc
import ibis
import ibis.common.exceptions as com
import ibis.expr.datatypes as dt
import pandas as pd
import pyarrow as pa
import pytest
import requests
from conjure_python_client import ConjureHTTPError
from google.rpc import error_details_pb2, status_pb2

import nominal.ibis as nibis
from nominal.core.client import NominalClient
from nominal.exceptions import NominalAuthenticationError, NominalInvalidArgumentError, NominalPermissionDeniedError
from nominal.experimental.http_transcoding import with_http_shim
from nominal.protos.sql.v1 import sql_pb2

WORKSPACE_RID = "ri.security.x.workspace.1"


def column(name: str, type_: str, nullable: bool = False) -> sql_pb2.SqlCatalogColumn:
    if type_ == "MAP":
        string = sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_VARCHAR)
        data_type = sql_pb2.SqlCatalogDataType(map=sql_pb2.SqlCatalogMapType(key=string, value=string))
    else:
        data_type = sql_pb2.SqlCatalogDataType(
            scalar=sql_pb2.SqlCatalogScalarType.Value(f"SQL_CATALOG_SCALAR_TYPE_{type_}")
        )
    return sql_pb2.SqlCatalogColumn(name=name, type=type_, nullable=nullable, data_type=data_type)


CATALOG = sql_pb2.SqlCatalog(
    tables=[
        sql_pb2.SqlCatalogTable(
            name="points_double",
            columns=[
                column("ts", "TIMESTAMP"),
                column("value", "DOUBLE", nullable=True),
                column("channel", "VARCHAR"),
                column("dataset_rid", "VARCHAR"),
                column("tags", "MAP"),
            ],
        ),
        sql_pb2.SqlCatalogTable(
            name="datasets",
            columns=[column("dataset_rid", "VARCHAR"), column("name", "VARCHAR")],
        ),
    ],
)

QUERY_RESULT = pa.table({"dataset_rid": ["ri.catalog.x.dataset.1"], "name": ["flight"]})


def arrow_ipc_bytes(table: pa.Table) -> bytes:
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue()


def query_call(payload: bytes, chunk_size: int = 7) -> MagicMock:
    """A cancellable gRPC call whose iterator yields arbitrary payload boundaries."""
    call = MagicMock()
    call.__iter__.return_value = iter(
        sql_pb2.SqlServiceQueryResponse(query_id="q", payload=payload[i : i + chunk_size])
        for i in range(0, len(payload), chunk_size)
    )
    return call


def make_client(query_result: pa.Table = QUERY_RESULT, chunk_size: int = 7) -> NominalClient:
    """Client whose SQL stub serves the fixture catalog and streams `query_result` in small payload chunks."""
    clients = MagicMock()
    clients.resolve_default_workspace_rid.return_value = WORKSPACE_RID
    clients.sql.GetSqlCatalog.return_value = sql_pb2.GetSqlCatalogResponse(sql_catalog=CATALOG)

    def query(request: sql_pb2.SqlServiceQueryRequest) -> MagicMock:
        return query_call(arrow_ipc_bytes(query_result), chunk_size)

    clients.sql.Query.side_effect = query
    return NominalClient(_clients=clients)


@pytest.fixture
def client() -> NominalClient:
    return make_client()


@pytest.fixture
def backend(client: NominalClient) -> nibis.Backend:
    return nibis.connect(client)


def test_ibis_entry_point_connects_with_a_client(client: NominalClient) -> None:
    """ibis.nominal.connect returns a backend that fetches the SQL catalog once and lists its tables."""
    con = ibis.nominal.connect(client)
    assert isinstance(con, nibis.Backend)
    client._clients.sql.GetSqlCatalog.assert_called_once_with(sql_pb2.GetSqlCatalogRequest())
    assert con.list_tables() == ["datasets", "points_double"]
    client._clients.sql.GetSqlCatalog.assert_called_once()


def http_backend(monkeypatch: pytest.MonkeyPatch, status: int, body: bytes) -> nibis.Backend:
    """Connect through the HTTP shim with an empty catalog and one streamed query response."""
    client = NominalClient.from_token("test", "https://example.test/api", workspace_rid=WORKSPACE_RID)

    def response(data: bytes, status_code: int = 200) -> requests.Response:
        reply = requests.Response()
        reply.status_code = status_code
        reply.raw = io.BytesIO(data)
        reply.headers["content-type"] = "application/json"
        return reply

    workspace = response(json.dumps({"workspace": {"rid": WORKSPACE_RID}}).encode())
    catalog = response(b"{}")
    query = response(body, status)
    if status == 200:
        query.headers["content-type"] = "application/octet-stream"
    monkeypatch.setattr(requests.Session, "send", MagicMock(side_effect=[workspace, catalog, query]))
    return nibis.connect(with_http_shim(client))


def test_raw_sql_reads_arrow_over_http(monkeypatch: pytest.MonkeyPatch) -> None:
    """A complete Arrow stream can be read and closed through the HTTP shim."""
    con = http_backend(monkeypatch, 200, arrow_ipc_bytes(QUERY_RESULT))
    assert con.raw_sql("SELECT * FROM datasets").equals(QUERY_RESULT)


@pytest.mark.parametrize("name", ["NominalSqlV1:SqlErrorInvalidQuery", "Sql:InvalidQuery"])
def test_raw_sql_http_diagnostics(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """Preserve multiline SQL details beyond the SDK error preview, the query ID and the original errors."""
    detail = "unknown column\n" + "x" * 500 + "\n  ^"
    body = {"errorName": name, "errorCode": "INVALID_ARGUMENT", "parameters": {"detail": detail, "sqlQueryId": "q-1"}}
    con = http_backend(monkeypatch, 400, json.dumps(body).encode())
    with pytest.raises(nibis.NominalSqlError) as raised:
        con.raw_sql("SELECT unknown FROM datasets")
    message = str(raised.value)
    assert f"INVALID_ARGUMENT: {name}" in message
    assert detail in message
    assert "sqlQueryId: q-1" in message
    assert isinstance(raised.value.__cause__, NominalInvalidArgumentError)
    assert isinstance(raised.value.__cause__.__cause__, ConjureHTTPError)


@pytest.mark.parametrize(
    "status,code,name,expected",
    [
        (400, "INVALID_ARGUMENT", "Default:InvalidArgument", NominalInvalidArgumentError),
        (401, "UNAUTHORIZED", "NominalSqlV1:SqlErrorUnauthenticated", NominalAuthenticationError),
        (403, "PERMISSION_DENIED", "NominalSqlV1:SqlErrorPermissionDenied", NominalPermissionDeniedError),
    ],
)
def test_raw_sql_http_sdk_errors(
    monkeypatch: pytest.MonkeyPatch, status: int, code: str, name: str, expected: type[Exception]
) -> None:
    """SQL access errors and unrelated gateway errors retain their SDK types."""
    con = http_backend(monkeypatch, status, json.dumps({"errorName": name, "errorCode": code}).encode())
    with pytest.raises(expected):
        con.raw_sql("SELECT * FROM datasets")


def test_workspace_comes_from_the_client(backend: nibis.Backend, client: NominalClient) -> None:
    """Queries run in the client's default workspace."""
    assert backend.workspace_rid == WORKSPACE_RID
    client._clients.resolve_default_workspace_rid.assert_called_once_with()


def test_list_tables_from_catalog(backend: nibis.Backend) -> None:
    """list_tables returns the catalog's table names in sorted order."""
    assert backend.list_tables() == ["datasets", "points_double"]


def test_reconnect_refreshes_catalog(backend: nibis.Backend, client: NominalClient) -> None:
    """Reconnecting fetches the catalog again so newly added tables become visible."""
    assert backend.list_tables() == ["datasets", "points_double"]
    client._clients.sql.GetSqlCatalog.assert_called_once()

    updated_response = sql_pb2.GetSqlCatalogResponse(sql_catalog=CATALOG)
    updated_response.sql_catalog.tables.add(name="new_table", columns=[column("value", "INTEGER")])
    client._clients.sql.GetSqlCatalog.return_value = updated_response
    backend.reconnect()
    assert client._clients.sql.GetSqlCatalog.call_count == 2

    assert backend.list_tables() == ["datasets", "new_table", "points_double"]
    assert client._clients.sql.GetSqlCatalog.call_count == 2


def test_schema_types_from_catalog(backend: nibis.Backend) -> None:
    """Table schemas use the catalog's column types and nullability."""
    schema = backend.table("points_double").schema()
    assert schema["ts"].is_timestamp()
    assert schema["value"].is_float64()
    assert schema["value"].nullable
    assert not schema["channel"].nullable
    assert schema["tags"].is_map()


def test_unknown_table_raises(backend: nibis.Backend) -> None:
    """Opening a table that is not in the catalog raises TableNotFound."""
    with pytest.raises(com.TableNotFound):
        backend.table("nope")


def test_query_request_carries_workspace_and_arrow_format(backend: nibis.Backend, client: NominalClient) -> None:
    """Queries request Arrow results in the client's workspace without a row cap."""
    backend.table("datasets").select("dataset_rid", "name").to_pandas()
    request = client._clients.sql.Query.call_args.args[0]
    assert request.workspace_rid == WORKSPACE_RID
    assert request.result_format == sql_pb2.SQL_SERVICE_QUERY_RESULT_FORMAT_ARROW_STREAM
    assert not request.HasField("max_rows")


def test_raw_sql_schema_probe_sets_max_rows(backend: nibis.Backend, client: NominalClient) -> None:
    """con.sql learns the result schema by fetching at most one row."""
    backend.sql("SELECT dataset_rid, name FROM datasets")
    assert client._clients.sql.Query.call_args.args[0].max_rows == 1


def test_execute_returns_selected_columns(backend: nibis.Backend) -> None:
    """to_pandas returns exactly the selected columns and their values."""
    df = backend.table("datasets").select("dataset_rid", "name").to_pandas()
    assert list(df.columns) == ["dataset_rid", "name"]
    assert df["name"][0] == "flight"


def test_fewer_columns_than_requested_raises() -> None:
    """A result that is missing a requested column raises NominalSqlError."""
    con = nibis.connect(make_client(query_result=pa.table({"dataset_rid": ["ri.catalog.x.dataset.1"]})))
    with pytest.raises(nibis.NominalSqlError, match="expected"):
        con.table("datasets").select("dataset_rid", "name").to_pandas()


def test_to_pyarrow_batches_reassembles_the_stream_across_payload_chunks(backend: nibis.Backend) -> None:
    """Payload boundaries are arbitrary byte offsets, not record-batch boundaries."""
    expr = backend.table("datasets").select("dataset_rid", "name")
    with expr.to_pyarrow_batches() as reader:
        table = reader.read_all()
    assert table.column_names == ["dataset_rid", "name"]
    assert table.num_rows == 1


def test_closing_batch_reader_cancels_query_immediately(client: NominalClient) -> None:
    """Explicit close cancels the RPC while the batch reader remains referenced."""
    call = query_call(arrow_ipc_bytes(QUERY_RESULT))
    client._clients.sql.Query.side_effect = None
    client._clients.sql.Query.return_value = call
    reader = nibis.connect(client).table("datasets").to_pyarrow_batches()
    reader.read_next_batch()
    call.cancel.assert_not_called()

    reader.close()

    call.cancel.assert_called_once_with()


@pytest.mark.parametrize(
    "operation", ["raw_sql", "batches", "schema_probe", "invalid_stream", "invalid_columns", "invalid_cast"]
)
def test_query_rpc_is_cancelled_on_completion_or_error(client: NominalClient, operation: str) -> None:
    """Schema probes, materialized reads, and stream/conversion failures all release the RPC."""
    result = pa.table({"value": ["not numeric"]}) if operation == "invalid_cast" else QUERY_RESULT
    payload = b"invalid Arrow" if operation == "invalid_stream" else arrow_ipc_bytes(result)
    call = query_call(payload)
    client._clients.sql.Query.side_effect = None
    client._clients.sql.Query.return_value = call
    con = nibis.connect(client)
    match operation:
        case "raw_sql":
            assert con.raw_sql("SELECT * FROM datasets").equals(QUERY_RESULT)
        case "batches":
            reader = con.table("datasets").to_pyarrow_batches()
            assert isinstance(reader, pa.RecordBatchReader)
            assert reader.read_all().to_pydict() == QUERY_RESULT.to_pydict()
        case "schema_probe":
            con.sql("SELECT * FROM datasets")
        case "invalid_stream":
            with pytest.raises(pa.ArrowInvalid):
                con.raw_sql("SELECT * FROM datasets")
        case "invalid_columns" | "invalid_cast":
            expr = con.table("points_double").select("value")
            reader = expr.to_pyarrow_batches()
            with pytest.raises(pa.ArrowInvalid):
                reader.read_all()
    call.cancel.assert_called_once_with()


def test_write_operations_are_rejected(backend: nibis.Backend) -> None:
    """Write operations raise UnsupportedOperationError because the SQL API is read-only."""
    with pytest.raises(com.UnsupportedOperationError):
        backend.create_table("t", schema={"a": "int64"})


@pytest.mark.parametrize("output", ["pandas", "batches"])
@pytest.mark.parametrize("rich_details", [False, True])
def test_query_errors_preserve_diagnostics_and_cancel_rpc(
    backend: nibis.Backend,
    client: NominalClient,
    output: str,
    rich_details: bool,
    fake_rpc_error: Callable[..., grpc.RpcError],
) -> None:
    """Query failures retain SQL diagnostics and cancel the RPC across result formats."""
    status = status_pb2.Status(code=3, message="Invalid query")
    status.details.add().Pack(
        error_details_pb2.ErrorInfo(
            domain="sql", reason="INVALID_QUERY", metadata={"detail": "unknown column", "sqlQueryId": "query-123"}
        )
    )

    error = fake_rpc_error(
        grpc.StatusCode.INVALID_ARGUMENT,
        status.message if rich_details else "unknown column",
        (("grpc-status-details-bin", status.SerializeToString()),) if rich_details else (),
    )

    def failing_query(request: sql_pb2.SqlServiceQueryRequest) -> Iterator[sql_pb2.SqlServiceQueryResponse]:
        raise error
        yield

    call = MagicMock()
    call.__iter__.return_value = failing_query(sql_pb2.SqlServiceQueryRequest())
    client._clients.sql.Query.side_effect = None
    client._clients.sql.Query.return_value = call
    if output == "batches":
        error_type = pa.ArrowInvalid
    else:
        error_type = nibis.NominalSqlError if rich_details else NominalInvalidArgumentError
    with pytest.raises(error_type, match="unknown column") as exc_info:
        expr = backend.table("datasets").select("name")
        match output:
            case "pandas":
                expr.to_pandas()
            case "batches":
                with expr.to_pyarrow_batches() as reader:
                    reader.read_all()
    if rich_details:
        assert "query-123" in str(exc_info.value)
    if output == "pandas":
        assert exc_info.value.__cause__ is error
    call.cancel.assert_called_once_with()


def test_query_submission_error_includes_sql_details(
    backend: nibis.Backend, client: NominalClient, fake_rpc_error: Callable[..., grpc.RpcError]
) -> None:
    """A query submission failure includes SQL details, even after a malformed entry."""
    status = status_pb2.Status(code=3, message="Invalid query")
    status.details.add(type_url="type.googleapis.com/google.rpc.ErrorInfo", value=b"\xff")
    status.details.add().Pack(
        error_details_pb2.ErrorInfo(
            domain="nominal.sql.v1",
            reason="SQL_ERROR_INVALID_QUERY",
            metadata={"detail": "unknown column", "sqlQueryId": "query-123"},
        )
    )
    error = fake_rpc_error(
        grpc.StatusCode.INVALID_ARGUMENT, status.message, (("grpc-status-details-bin", status.SerializeToString()),)
    )
    client._clients.sql.Query.side_effect = error

    with pytest.raises(nibis.NominalSqlError, match="unknown column") as exc_info:
        backend.table("datasets").select("name").to_pyarrow()
    assert "query-123" in str(exc_info.value)
    assert exc_info.value.__cause__ is error


def test_catalog_error_includes_sql_details(
    client: NominalClient, fake_rpc_error: Callable[..., grpc.RpcError]
) -> None:
    """Catalog failures raise NominalSqlError with SQL service details and the original cause."""
    status = status_pb2.Status(code=13, message="Catalog request failed")
    status.details.add().Pack(
        error_details_pb2.ErrorInfo(domain="sql", reason="CATALOG_FAILURE", metadata={"detail": "catalog unavailable"})
    )
    error = fake_rpc_error(
        grpc.StatusCode.INTERNAL, status.message, (("grpc-status-details-bin", status.SerializeToString()),)
    )
    client._clients.sql.GetSqlCatalog.side_effect = error

    with pytest.raises(nibis.NominalSqlError, match="catalog unavailable") as exc_info:
        nibis.connect(client)
    assert exc_info.value.__cause__ is error


def test_module_imports_cleanly_in_fresh_interpreter() -> None:
    """Importing nominal.ibis before anything else from nominal must not trip an import cycle."""
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, "-c", "from nominal.ibis import Backend, connect"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_to_pyarrow_returns_table_column_and_scalar_shapes() -> None:
    """to_pyarrow returns a Table, ChunkedArray, or Scalar matching the expression's shape."""
    con = nibis.connect(make_client(query_result=pa.table({"value": [1.5]})))
    value = con.table("points_double").value

    table = value.as_table().to_pyarrow()
    assert isinstance(table, pa.Table)
    assert table.equals(pa.table({"value": [1.5]}))

    column = value.to_pyarrow()
    assert isinstance(column, pa.ChunkedArray)
    assert column.to_pylist() == [1.5]

    scalar = value.max().name("value").to_pyarrow()
    assert isinstance(scalar, pa.Scalar)
    assert scalar.as_py() == 1.5


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
@pytest.mark.parametrize("limit, expected_limit", [(None, None), (3, 3), ("default", 7)])
def test_bound_parameters_and_limits_reach_sql(
    output: str, limit: int | str | None, expected_limit: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound parameters and row limits are compiled into the SQL sent for every output path."""
    client = make_client(query_result=pa.table({"value": [1.5]}))
    con = nibis.connect(client)
    points = con.table("points_double")
    offset = ibis.param("float64")
    expr = points.select((points.value + offset).name("value"))

    monkeypatch.setattr(ibis.options.sql, "default_limit", 7)
    match output:
        case "pandas":
            expr.to_pandas(params={offset: 2.0}, limit=limit)
        case "arrow":
            expr.to_pyarrow(params={offset: 2.0}, limit=limit)
        case "batches":
            with expr.to_pyarrow_batches(params={offset: 2.0}, limit=limit) as reader:
                reader.read_all()

    sql = client._clients.sql.Query.call_args.args[0].query
    assert " + 2.0" in sql
    if expected_limit is None:
        assert "LIMIT" not in sql
    else:
        assert f"LIMIT {expected_limit}" in sql


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
def test_invalid_string_limit_rejected_before_query(output: str) -> None:
    """A string limit other than 'default' raises ValueError without sending a query."""
    client = make_client(query_result=pa.table({"value": [1.5]}))
    con = nibis.connect(client)
    expr = con.table("points_double").select("value")

    with pytest.raises(ValueError, match="Invalid limit"):
        match output:
            case "pandas":
                expr.to_pandas(limit="10")
            case "arrow":
                expr.to_pyarrow(limit="10")
            case "batches":
                expr.to_pyarrow_batches(limit="10")

    client._clients.sql.Query.assert_not_called()


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
def test_native_max_preserves_numeric_result(output: str) -> None:
    """Native Ibis aggregates retain their numeric type through every result path."""
    con = nibis.connect(make_client(query_result=pa.table({"maximum": [1.5]})))
    points = con.table("points_double")
    expr = points.aggregate(maximum=points.value.max())
    assert expr.schema()["maximum"].is_float64()
    match output:
        case "pandas":
            result = expr.to_pandas()
            assert result["maximum"].dtype.kind == "f"
            assert result["maximum"].tolist() == [1.5]
        case "arrow":
            table = expr.to_pyarrow()
            assert table.schema.field("maximum").type == pa.float64()
            assert table.column("maximum").to_pylist() == [1.5]
        case "batches":
            with expr.to_pyarrow_batches() as reader:
                table = reader.read_all()
            assert table.schema.field("maximum").type == pa.float64()
            assert table.column("maximum").to_pylist() == [1.5]


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
@pytest.mark.parametrize(
    "names",
    [["name", "dataset_rid"], ["first", "second"], ["dataset_rid"], ["dataset_rid", "name", "extra_sort_key"]],
)
@pytest.mark.parametrize("empty", [False, True])
def test_unexpected_columns_are_not_reordered_or_renamed(output: str, names: list[str], empty: bool) -> None:
    """All output paths reject columns that do not match the requested projection."""
    con = nibis.connect(
        make_client(pa.table({name: pa.array([] if empty else ["value"], type=pa.string()) for name in names}))
    )
    expr = con.table("datasets")
    error_type = pa.ArrowInvalid if output == "batches" else nibis.NominalSqlError
    with pytest.raises(error_type, match="Server returned columns"):
        match output:
            case "pandas":
                expr.to_pandas()
            case "arrow":
                expr.to_pyarrow()
            case "batches":
                with expr.to_pyarrow_batches() as reader:
                    reader.read_all()


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
def test_incompatible_result_type_raises(output: str) -> None:
    """Failed conversions retain their diagnostic in the result format's exception type."""
    con = nibis.connect(make_client(pa.table({"value": ["not a number"]})))
    expr = con.table("points_double").select("value")
    error_type = pa.ArrowInvalid if output == "batches" else nibis.NominalSqlError
    with pytest.raises(error_type, match="not castable"):
        match output:
            case "pandas":
                expr.to_pandas()
            case "arrow":
                expr.to_pyarrow()
            case "batches":
                with expr.to_pyarrow_batches() as reader:
                    reader.read_all()


@pytest.mark.parametrize(
    ("scalar", "expected"),
    [
        ("VARCHAR", dt.string),
        ("BOOLEAN", dt.boolean),
        ("INTEGER", dt.int32),
        ("BIGINT", dt.int64),
        ("DOUBLE", dt.float64),
        ("TIMESTAMP", dt.Timestamp(timezone="UTC", scale=9)),
        ("VARIANT", dt.string),
    ],
)
def test_catalog_scalar_types(client: NominalClient, scalar: str, expected: dt.DataType) -> None:
    """Each catalog scalar type maps to the matching Ibis type."""
    client._clients.sql.GetSqlCatalog.return_value.sql_catalog.CopyFrom(
        sql_pb2.SqlCatalog(tables=[sql_pb2.SqlCatalogTable(name="typed", columns=[column("value", scalar, True)])])
    )
    assert nibis.connect(client).table("typed").schema()["value"] == expected


@pytest.mark.parametrize("output,unit", [("pandas", "ns"), ("arrow", "us"), ("batches", "ns")])
def test_timestamp_columns_are_utc(output: str, unit: str) -> None:
    """Timestamp results keep their UTC timezone and precision in each result format."""
    instant = pd.Timestamp("2026-06-18 15:00:36.600000123", tz="UTC").floor(unit)
    result = pa.table({"ts": pa.array([instant], type=pa.timestamp(unit, tz="UTC"))})
    expr = nibis.connect(make_client(result)).table("points_double").select("ts")
    match output:
        case "pandas":
            column = expr.to_pandas()["ts"]
            assert column.dtype == pd.DatetimeTZDtype(unit="ns", tz="UTC")
            assert column.tolist() == [instant]
        case "arrow":
            table = expr.to_pyarrow()
            assert table.schema.field("ts").type == pa.timestamp("ns", tz="UTC")
            assert table["ts"].to_pylist() == [instant]
        case "batches":
            with expr.to_pyarrow_batches() as reader:
                table = reader.read_all()
            assert table.schema.field("ts").type == pa.timestamp("ns", tz="UTC")
            assert table["ts"].to_pylist() == [instant]


def test_nested_catalog_types_round_trip() -> None:
    """Nested array and map catalog types round-trip through query results."""
    string = sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_VARCHAR)
    links = sql_pb2.SqlCatalogDataType(
        array_element=sql_pb2.SqlCatalogDataType(map=sql_pb2.SqlCatalogMapType(key=string, value=string))
    )
    catalog = sql_pb2.SqlCatalog(
        tables=[
            sql_pb2.SqlCatalogTable(
                name="assets",
                columns=[sql_pb2.SqlCatalogColumn(name="links", type="ARRAY", data_type=links, nullable=True)],
            )
        ]
    )
    result = pa.table(
        {"links": [[[("url", "https://nominal.io"), ("label", "Nominal")]]]},
        schema=pa.schema([pa.field("links", pa.list_(pa.map_(pa.string(), pa.string())))]),
    )
    client = make_client(result)
    client._clients.sql.GetSqlCatalog.return_value.sql_catalog.CopyFrom(catalog)
    expr = nibis.connect(client).table("assets")
    assert expr.schema()["links"] == dt.Array(dt.Map(dt.string, dt.string))
    assert expr.to_pyarrow().equals(result)


@pytest.mark.parametrize(
    ("data_type", "message"),
    [
        (sql_pb2.SqlCatalogDataType(), "Missing or unsupported catalog data_type"),
        (
            sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_UNSPECIFIED),
            "Unsupported catalog scalar type",
        ),
        (sql_pb2.SqlCatalogDataType(scalar=999), "Unsupported catalog scalar type"),
        (
            sql_pb2.SqlCatalogDataType(
                map=sql_pb2.SqlCatalogMapType(
                    key=sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_ANY),
                    value=sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_VARCHAR),
                )
            ),
            "Catalog type ANY",
        ),
    ],
)
def test_unsupported_catalog_type_only_blocks_its_table(
    client: NominalClient, data_type: sql_pb2.SqlCatalogDataType, message: str
) -> None:
    """An unsupported catalog column type fails only its own table; other tables stay usable."""
    catalog = client._clients.sql.GetSqlCatalog.return_value.sql_catalog
    catalog.tables.add(
        name="points_struct", columns=[sql_pb2.SqlCatalogColumn(name="value", type="MAP", data_type=data_type)]
    )
    con = nibis.connect(client)
    assert con.list_tables() == ["datasets", "points_double", "points_struct"]
    assert con.table("datasets").columns == ("dataset_rid", "name")
    with pytest.raises(nibis.NominalSqlError, match=message + ".*points_struct.value"):
        con.table("points_struct")


@pytest.mark.parametrize("output", ["pandas", "arrow", "batches"])
def test_points_struct_value_is_json_text(output: str) -> None:
    """Dynamic MAP<ANY, ANY> values are returned as JSON text on every output path."""
    value = {"location": {"lat": 42.5}, "tags": ["flight", "test"], "count": 10, "valid": True}
    text = json.dumps(value)
    client = make_client(pa.table({"value": pa.array([text, None], type=pa.string())}))
    any_type = sql_pb2.SqlCatalogDataType(scalar=sql_pb2.SQL_CATALOG_SCALAR_TYPE_ANY)
    client._clients.sql.GetSqlCatalog.return_value.sql_catalog.tables.add(
        name="points_struct",
        columns=[
            sql_pb2.SqlCatalogColumn(
                name="value",
                type="MAP",
                nullable=True,
                data_type=sql_pb2.SqlCatalogDataType(map=sql_pb2.SqlCatalogMapType(key=any_type, value=any_type)),
            )
        ],
    )
    con = nibis.connect(client)
    expr = con.table("points_struct").select("value")
    assert expr.schema()["value"] == dt.string
    assert con.table("points_double").schema()["tags"].is_map()
    assert "CAST" not in con.compile(expr)
    match output:
        case "pandas":
            values = expr.to_pandas()["value"].tolist()
        case "arrow":
            values = expr.to_pyarrow()["value"].to_pylist()
        case "batches":
            with expr.to_pyarrow_batches() as reader:
                values = reader.read_all()["value"].to_pylist()
    assert len(values) == 2
    assert values[0] == text
    assert pd.isna(values[1])
    assert json.loads(values[0]) == value
