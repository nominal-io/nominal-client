from unittest.mock import MagicMock

import pytest

from nominal.core.workbook import WorkbookType
from nominal.experimental.migration.migration_cli import _update_demo_workbooks, _validate_demo_workbook_metadata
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


def _make_runner(new_rids: list[str]) -> MagicMock:
    runner = MagicMock()
    runner.migration_state.rid_mapping = {
        ResourceType.WORKBOOK.value: {f"ri.notebook.source.{i}": rid for i, rid in enumerate(new_rids)}
    }
    return runner


def test_update_demo_workbooks_appends_new_rids_after_existing_without_duplicates() -> None:
    """Newly migrated workbook RIDs are appended after the existing demo list, de-duplicated, order preserved."""
    client = _make_target_client(["ri.notebook.a", "ri.notebook.b"])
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


@pytest.mark.parametrize(
    ("workbook_type", "properties"),
    [(WorkbookType.REPORT, {}), (WorkbookType.WORKBOOK, {"nominalResourceKind": "report"})],
    ids=["typed", "legacy"],
)
def test_demo_validation_ignores_reports_without_description_or_labels(
    workbook_type: WorkbookType, properties: dict[str, str]
) -> None:
    """Reports are not demo workbooks, so a missing description or labels does not fail validation."""
    report = MagicMock(title="Report", description="", workbook_type=workbook_type, properties=properties)
    asset_resources = MagicMock()
    asset_resources.asset.search_workbooks.return_value = [report]
    resources = MagicMock(source_assets={"asset": asset_resources})

    assert _validate_demo_workbook_metadata(MagicMock(), resources)
    report._get_latest_api.assert_not_called()


def test_demo_validation_still_flags_workbooks_without_description_or_labels() -> None:
    """A plain workbook with no description or labels still fails validation."""
    workbook = MagicMock(title="WB", description="", workbook_type=WorkbookType.WORKBOOK, properties={})
    workbook._get_latest_api.return_value.metadata.labels = []
    asset_resources = MagicMock()
    asset_resources.asset.search_workbooks.return_value = [workbook]
    resources = MagicMock(source_assets={"asset": asset_resources})

    assert not _validate_demo_workbook_metadata(MagicMock(), resources)
