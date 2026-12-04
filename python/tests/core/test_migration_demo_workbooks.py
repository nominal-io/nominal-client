import logging
from unittest.mock import MagicMock

import pytest

from nominal.core.workbook import WorkbookType
from nominal.experimental.migration.migration_cli import (
    _log_workbook_counts,
    _update_demo_workbooks,
)
from nominal.experimental.migration.resource_type import ResourceType
from nominal.protos.sandbox.v1 import sandbox_workspace_pb2

_WORKSPACE_RID = "ri.workspace.main.workspace.target"


def _make_target_client(existing_rids: list[str]) -> MagicMock:
    client = MagicMock()
    client.get_workspace.return_value.rid = _WORKSPACE_RID
    client._clients.sandbox_workspace.GetDemoWorkbooks.return_value = sandbox_workspace_pb2.GetDemoWorkbooksResponse(
        notebook_rids=existing_rids
    )
    return client


def _notebook_metadata(rid: str, notebook_type: str, properties: dict[str, str] | None = None) -> MagicMock:
    notebook = MagicMock(rid=rid)
    notebook.metadata.notebook_type.value = notebook_type
    notebook.metadata.properties = properties or {}
    return notebook


def _make_runner(new_rids: list[str]) -> MagicMock:
    runner = MagicMock()
    runner.migration_state.rid_mapping = {
        ResourceType.WORKBOOK.value: {f"ri.notebook.source.{i}": rid for i, rid in enumerate(new_rids)}
    }
    return runner


def test_update_demo_workbooks_appends_new_rids_after_existing_without_duplicates() -> None:
    """Newly migrated workbook RIDs are appended after the existing demo list, de-duplicated, order preserved."""
    client = _make_target_client(["ri.notebook.a", "ri.notebook.b"])
    client._clients.notebook.batch_get_metadata.return_value = [
        _notebook_metadata("ri.notebook.b", "WORKBOOK"),
        _notebook_metadata("ri.notebook.c", "WORKBOOK"),
    ]
    runner = _make_runner(["ri.notebook.b", "ri.notebook.c"])

    _update_demo_workbooks(client, runner)

    stub = client._clients.sandbox_workspace
    get_request = stub.GetDemoWorkbooks.call_args.args[0]
    assert get_request.workspace_rid == _WORKSPACE_RID
    set_request = stub.SetDemoWorkbooks.call_args.args[0]
    assert set_request.workspace_rid == _WORKSPACE_RID
    assert list(set_request.request.notebook_rids) == ["ri.notebook.a", "ri.notebook.b", "ri.notebook.c"]


def test_update_demo_workbooks_skips_sandbox_calls_when_no_workbooks_migrated() -> None:
    """When the migration created no workbooks, the demo list is left untouched (no sandbox RPCs)."""
    client = _make_target_client([])
    runner = _make_runner([])

    _update_demo_workbooks(client, runner)

    client._clients.sandbox_workspace.GetDemoWorkbooks.assert_not_called()
    client._clients.sandbox_workspace.SetDemoWorkbooks.assert_not_called()


def test_update_demo_workbooks_leaves_out_reports_and_keeps_unlisted_rids() -> None:
    """Typed and legacy reports are left out; workbooks and RIDs the metadata call omits are kept in order."""
    client = _make_target_client([])
    client._clients.notebook.batch_get_metadata.return_value = [
        _notebook_metadata("ri.notebook.typed", "REPORT"),
        _notebook_metadata("ri.notebook.legacy", "WORKBOOK", {"nominalResourceKind": "report"}),
        _notebook_metadata("ri.notebook.plain", "WORKBOOK"),
    ]
    runner = _make_runner(["ri.notebook.typed", "ri.notebook.legacy", "ri.notebook.plain", "ri.notebook.unlisted"])

    _update_demo_workbooks(client, runner)

    set_request = client._clients.sandbox_workspace.SetDemoWorkbooks.call_args.args[0]
    assert list(set_request.request.notebook_rids) == ["ri.notebook.plain", "ri.notebook.unlisted"]


def test_update_demo_workbooks_skips_sandbox_calls_when_only_reports_migrated() -> None:
    """When every migrated notebook is a report, the demo list is left untouched."""
    client = _make_target_client([])
    client._clients.notebook.batch_get_metadata.return_value = [_notebook_metadata("ri.notebook.typed", "REPORT")]

    _update_demo_workbooks(client, _make_runner(["ri.notebook.typed"]))

    client._clients.sandbox_workspace.SetDemoWorkbooks.assert_not_called()


def test_prep_summary_counts_typed_and_legacy_reports(caplog: pytest.LogCaptureFixture) -> None:
    """The prep summary counts reports of either form on their own line."""
    workbooks = [
        MagicMock(workbook_type=WorkbookType.REPORT, properties={}),
        MagicMock(workbook_type=WorkbookType.WORKBOOK, properties={"nominalResourceKind": "report"}),
        MagicMock(workbook_type=WorkbookType.WORKBOOK, properties={}),
    ]

    with caplog.at_level(logging.INFO, logger="nominal.experimental.migration.migration_cli"):
        _log_workbook_counts(workbooks, {"single"})

    assert "Reports: 2" in caplog.text
