from __future__ import annotations

import dataclasses
from unittest.mock import MagicMock

import pytest
from conjure_python_client import ConjureEncoder
from nominal_api import scout, scout_notebook_api

from nominal.core.workbook import Workbook, WorkbookType
from tests.core._workbook_fixtures import notebook_response


def _metadata(
    data_scope: scout_notebook_api.NotebookDataScope,
    *,
    title: str = "Server title",
    notebook_type: scout_notebook_api.NotebookType = scout_notebook_api.NotebookType.WORKBOOK,
) -> scout_notebook_api.NotebookMetadata:
    return scout_notebook_api.NotebookMetadata(
        created_at="2026-10-07T00:00:00Z",
        created_by_rid="creator-rid",
        data_scope=data_scope,
        description="Latest description",
        is_archived=False,
        is_draft=False,
        labels=["flight"],
        lock=scout_notebook_api.Lock(is_locked=False),
        notebook_type=notebook_type,
        properties={"campaign": "October"},
        title=title,
    )


def _notebook(metadata: scout_notebook_api.NotebookMetadata) -> scout_notebook_api.Notebook:
    return notebook_response(metadata, rid="duplicated-workbook-rid")


@pytest.fixture
def workbook(mock_clients: MagicMock) -> Workbook:
    mock_clients.notebook = MagicMock(spec=scout.NotebookService)
    mock_clients.notebook.duplicate.return_value = _notebook(
        _metadata(scout_notebook_api.NotebookDataScope(run_rids=[]))
    )
    mock_clients.notebook.get.side_effect = AssertionError(
        "Should use the route response without fetching the workbook"
    )
    mock_clients.resolve_default_workspace_rid.return_value = "workspace-rid"
    return Workbook(
        rid="source-workbook-rid",
        title="Flight review",
        description="Cached description",
        labels=("cached-label",),
        properties={"campaign": "cached"},
        workbook_type=WorkbookType.WORKBOOK,
        run_rids=["cached-run-rid"],
        asset_rids=None,
        _clients=mock_clients,
    )


def test_clone_leaves_inherited_metadata_to_server(workbook: Workbook, mock_clients: MagicMock) -> None:
    """Cached fields must not replace the server's latest title, description, or scope."""
    mock_clients.notebook.duplicate.return_value = _notebook(
        _metadata(
            scout_notebook_api.NotebookDataScope(asset_rids=["latest-asset-rid"]),
            title="Latest flight review - copy",
        )
    )

    result = workbook.clone()

    request = mock_clients.notebook.duplicate.call_args.args[1]
    assert request.title is None
    assert request.description is None
    assert request.data_scope is None
    assert request.labels is None
    assert request.properties is None
    assert request.is_draft is False
    assert request.is_locked is False
    assert result.title == "Latest flight review - copy"
    assert result.description == "Latest description"
    assert result.labels == ("flight",)
    assert result.properties == {"campaign": "October"}
    assert result.run_rids is None
    assert result.asset_rids == ["latest-asset-rid"]
    assert result is not workbook
    assert workbook.title == "Flight review"
    assert workbook.run_rids == ["cached-run-rid"]
    assert workbook.labels == ("cached-label",)
    assert workbook.properties == {"campaign": "cached"}
    mock_clients.notebook.create.assert_not_called()


def test_clone_preserves_empty_metadata_overrides(workbook: Workbook, mock_clients: MagicMock) -> None:
    """Empty values clear inherited metadata; None can still inherit the draft status."""
    workbook.clone("", "", labels=[], properties={}, is_draft=None)

    request = mock_clients.notebook.duplicate.call_args.args[1]
    assert request.title == ""
    assert request.description == ""
    assert request.labels == []
    assert request.properties == {}
    assert request.is_draft is None


@pytest.mark.parametrize("scope_type", ["runs", "assets"])
@pytest.mark.parametrize("rids", [["replacement-rid"], []])
def test_clone_replaces_or_clears_selected_scope(
    workbook: Workbook, mock_clients: MagicMock, scope_type: str, rids: list[str]
) -> None:
    """Selecting an empty scope must clear it instead of inheriting the source scope."""
    if scope_type == "runs":
        workbook.clone(runs=rids)
        expected_scope = {"type": "runRids", "runRids": rids}
    else:
        workbook.clone(assets=rids)
        expected_scope = {"type": "assetRids", "assetRids": rids}

    request = mock_clients.notebook.duplicate.call_args.args[1]
    assert ConjureEncoder().default(request)["dataScope"] == expected_scope


@pytest.mark.parametrize(("runs", "assets"), [(["run-rid"], ["asset-rid"]), ([], [])])
def test_clone_rejects_combined_data_scopes(
    workbook: Workbook, mock_clients: MagicMock, runs: list[str], assets: list[str]
) -> None:
    """Supplying both data scope arms fails before any API calls, even for empty lists."""
    with pytest.raises(ValueError, match="Only one of `runs` and `assets`"):
        workbook.clone(runs=runs, assets=assets)  # type: ignore[call-overload]

    mock_clients.notebook.duplicate.assert_not_called()
    mock_clients.resolve_default_workspace_rid.assert_not_called()


def test_update_applies_server_metadata_in_place(workbook: Workbook, mock_clients: MagicMock) -> None:
    """The update response is authoritative, including fields the caller did not change."""
    mock_clients.notebook.update_metadata.return_value = _metadata(
        scout_notebook_api.NotebookDataScope(asset_rids=["latest-asset-rid"]), title="Server accepted title"
    )

    result = workbook.update(title="Requested title")

    assert result is workbook
    assert workbook.title == "Server accepted title"
    assert workbook.description == "Latest description"
    assert workbook.run_rids is None
    assert workbook.asset_rids == ["latest-asset-rid"]
    assert workbook.created_by_rid == "creator-rid"
    assert workbook.labels == ("flight",)
    assert workbook.properties == {"campaign": "October"}

    cleared = _metadata(scout_notebook_api.NotebookDataScope(asset_rids=["latest-asset-rid"]))
    cleared.labels.clear()
    cleared.properties.clear()
    mock_clients.notebook.update_metadata.return_value = cleared

    workbook.update(labels=[], properties={})

    assert workbook.labels == ()
    assert workbook.properties == {}


@pytest.mark.parametrize(
    ("notebook_type", "expected"),
    [
        (scout_notebook_api.NotebookType.WORKBOOK, WorkbookType.WORKBOOK),
        (scout_notebook_api.NotebookType.COMPARISON_WORKBOOK, WorkbookType.COMPARISON_WORKBOOK),
        (scout_notebook_api.NotebookType.REPORT, WorkbookType.REPORT),
    ],
)
def test_from_conjure_maps_notebook_type(
    mock_clients: MagicMock, notebook_type: scout_notebook_api.NotebookType, expected: WorkbookType
) -> None:
    """Each supported notebook type becomes its workbook type."""
    metadata = _metadata(scout_notebook_api.NotebookDataScope(run_rids=[]), notebook_type=notebook_type)

    assert Workbook._from_conjure(mock_clients, _notebook(metadata)).workbook_type == expected


def test_from_conjure_rejects_analyst_ephemeral_workbook(mock_clients: MagicMock) -> None:
    """Notebook types the SDK does not model still raise rather than being mislabelled."""
    metadata = _metadata(
        scout_notebook_api.NotebookDataScope(run_rids=[]),
        notebook_type=scout_notebook_api.NotebookType.ANALYST_EPHEMERAL_WORKBOOK,
    )

    with pytest.raises(ValueError, match="Unknown workbook type"):
        Workbook._from_conjure(mock_clients, _notebook(metadata))


def test_report_nominal_url_points_at_reports_page(workbook: Workbook, mock_clients: MagicMock) -> None:
    """A report links to /reports/{rid}, which the app serves in place of /workbooks/{rid}."""
    mock_clients.app_base_url = "https://app.example.com"
    report = dataclasses.replace(workbook, workbook_type=WorkbookType.REPORT)

    assert report.nominal_url.endswith(f"/reports/{report.rid}")
    assert workbook.nominal_url.endswith(f"/workbooks/{workbook.rid}")
