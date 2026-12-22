import warnings
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from nominal.core import Asset, Checklist, DataReview, Integration, NominalClient
from nominal.core import streaming_checklist as streaming
from nominal.exceptions import NominalChecklistNotPublishedError, NominalNotFoundError
from nominal.protos.asset.v2 import asset_pb2
from nominal.protos.checklistexecutions.v1 import checklist_executions_pb2 as api
from nominal.protos.checklists.v1 import checklists_pb2
from nominal.protos.datareview.v2 import data_review_pb2
from nominal.protos.integrations.v1 import integrations_pb2
from nominal.protos.types import common_pb2
from nominal.protos.versioning.v1 import versioning_pb2


@pytest.fixture
def checklist():
    return Checklist(rid="checklist", name="Monitor", description="", properties={}, labels=[], _clients=MagicMock())


def _versioned_checklist(message: str, commit_id: str = "commit") -> checklists_pb2.Checklist:
    return checklists_pb2.Checklist(
        rid="checklist",
        metadata=checklists_pb2.ChecklistMetadata(title="Monitor", author_rid="author", is_published=True),
        commit=versioning_pb2.Commit(id=commit_id, message=message),
    )


def test_notification_configuration_preserves_options(checklist):
    """Typed destinations preserve tags, workbook, timezone and execution-error suppression."""
    integration = Integration._from_proto(MagicMock(), integrations_pb2.Integration(rid="integration"))
    until = datetime(2030, 1, 1, 12, 0, 0, 123456, tzinfo=timezone(timedelta(hours=2)))
    config = streaming.StreamingNotificationConfig(
        integration=integration, tags=["flight"], workbook="workbook", mute_until=until, mute_execution_errors=True
    )
    checklist.execute_streaming(
        ["asset"], notifications=[config], evaluation_delay=1_000_000_001, auto_create_events=True
    )
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    notification = config.notification_configurations[0]
    assert notification.integration_rid == "integration"
    assert notification.tags == ["flight"]
    assert notification.appended_workbook_rid == "workbook"
    assert notification.mute_until.ToDatetime(UTC) == until
    assert notification.notification_filters == [data_review_pb2.NotificationFilter.EXECUTION_ERROR]
    assert (config.evaluation_delay.seconds, config.evaluation_delay.nanos) == (1, 1)
    assert config.auto_create_events is True


@pytest.mark.parametrize("keyword", [False, True])
@pytest.mark.parametrize("integrations", [[], ["one", "two"]])
def test_existing_rid_calls_keep_their_behavior(checklist, integrations, keyword):
    """Legacy positional and keyword RID calls warn at the caller while preserving destinations and defaults."""
    with pytest.warns(UserWarning, match="integration_rids.*deprecated.*notifications") as caught:
        if keyword:
            checklist.execute_streaming(["asset"], integration_rids=integrations)
        else:
            checklist.execute_streaming(["asset"], integrations)
    assert len(caught) == 1
    assert caught[0].filename == __file__
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    assert [n.integration_rid for n in config.notification_configurations] == integrations
    assert all(n.tags == [] for n in config.notification_configurations)
    assert config.recovery_delay.seconds == 15
    assert config.auto_create_events is False


def test_conflicting_notification_arguments_fail_before_request(checklist):
    """Two notification inputs are rejected even when explicitly empty."""
    with pytest.raises(ValueError, match="integration_rids.*notifications"):
        checklist.execute_streaming(["asset"], [], notifications=[])
    checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.assert_not_called()


def test_naive_mute_time_is_rejected(checklist):
    """Mute deadlines require a timezone rather than silently using the caller's local zone."""
    with pytest.raises(ValueError, match="timezone"):
        checklist.execute_streaming(
            ["asset"],
            notifications=[streaming.StreamingNotificationConfig("integration", mute_until=datetime(2030, 1, 1))],
        )
    checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.assert_not_called()


def test_configuration_readback_can_be_reapplied(checklist):
    """Readback retains each asset's options and exact durations for a subsequent replacement."""
    raw = data_review_pb2.NotificationConfiguration(
        integration_rid="integration",
        tags=["flight"],
        appended_workbook_rid="workbook",
        mute_until=datetime(2030, 1, 1, microsecond=123456, tzinfo=UTC),
        notification_filters=[data_review_pb2.NotificationFilter.EXECUTION_ERROR],
    )
    response = api.GetStreamingChecklistResponse(
        streaming_checklist=api.StreamingChecklist(
            checklist_rid="checklist",
            asset_streaming_configurations=[
                api.AssetStreamingConfiguration(
                    asset_rid="asset",
                    auto_create_events=True,
                    evaluation_delay=common_pb2.Duration(seconds=1, nanos=1),
                    recovery_delay=common_pb2.Duration(seconds=20, nanos=123),
                    notification_configurations=[raw],
                ),
                api.AssetStreamingConfiguration(asset_rid="other", recovery_delay=common_pb2.Duration(seconds=15)),
            ],
        )
    )
    checklist._clients.checklist_execution.GetStreamingChecklist.return_value = response
    configurations = checklist.get_streaming_configurations()
    config = configurations["asset"]
    assert config.evaluation_delay == 1_000_000_001
    assert config.recovery_delay == 20_000_000_123
    assert config.notifications[0].mute_until == datetime(2030, 1, 1, microsecond=123456, tzinfo=UTC)
    assert config.notifications[0].mute_execution_errors is True
    assert configurations["other"].notifications == ()
    response.streaming_checklist.asset_streaming_configurations[0].notification_configurations[0].tags.append("later")
    assert config.notifications[0].tags == ("flight",)
    checklist.execute_streaming(
        ["asset"],
        notifications=config.notifications,
        evaluation_delay=config.evaluation_delay,
        recovery_delay=config.recovery_delay,
        auto_create_events=config.auto_create_events,
    )
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    assert config.notification_configurations[0].tags == ["flight"]
    assert config.recovery_delay.nanos == 123
    assert config.auto_create_events is True


def test_live_status_keeps_state_commit_and_parameter_indices(checklist):
    """Status readback distinguishes lifecycle states and preserves check identities including index zero."""
    running = api.StreamingChecklistRunning(
        commit_id="commit",
        check_live_statuses=[
            api.CheckLiveStatus(check_rid="check", check_implementation_index=0, check_status=api.CHECK_STATUS_PASS),
            api.CheckLiveStatus(check_rid="check", check_implementation_index=1, check_status=api.CHECK_STATUS_SKIPPED),
            api.CheckLiveStatus(check_rid="other", check_status=api.CHECK_STATUS_INVALID),
            api.CheckLiveStatus(check_rid="failure", check_status=api.CHECK_STATUS_FAIL),
        ],
    )
    checklist._clients.checklist_execution.BatchGetChecklistLiveStatuses.return_value = (
        api.BatchGetChecklistLiveStatusesResponse(
            checklist_live_statuses=[
                api.ChecklistLiveStatus(asset_rid="running", running=running),
                api.ChecklistLiveStatus(asset_rid="initializing", initializing=api.StreamingChecklistInitializing()),
                api.ChecklistLiveStatus(asset_rid="failed", failed=api.StreamingChecklistFailed()),
            ]
        )
    )
    statuses = checklist.get_streaming_status(["running", "initializing", "failed"])
    assert {asset: status.state.value for asset, status in statuses.items()} == {
        "running": "running",
        "initializing": "initializing",
        "failed": "failed",
    }
    assert statuses["running"].commit_id == "commit"
    assert [(c.check_rid, c.parameter_index, c.state.value) for c in statuses["running"].checks] == [
        ("check", 0, "pass"),
        ("check", 1, "skipped"),
        ("other", None, "invalid"),
        ("failure", None, "fail"),
    ]
    assert statuses["initializing"].commit_id is None
    assert statuses["initializing"].checks == ()
    assert statuses["failed"].commit_id is None
    assert statuses["failed"].checks == ()


def test_empty_asset_reads_do_not_request_status(checklist):
    """Empty read batches are local no-ops rather than invalid service requests."""
    assert checklist.get_streaming_status([]) == {}
    assert checklist._clients.checklist_execution.mock_calls == []


def test_default_notification_readback_and_asset_objects(checklist):
    """Unconfigured optional notification fields stay absent and asset objects normalize to RIDs."""
    config = streaming.StreamingNotificationConfig._from_proto(
        data_review_pb2.NotificationConfiguration(integration_rid="integration", tags=[])
    )
    assert config.mute_until is None
    assert config.workbook is None
    assert config.mute_execution_errors is False
    asset = Asset._from_proto(MagicMock(), asset_pb2.Asset(rid="asset"))
    checklist.execute_streaming([asset], notifications=[config])
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    assert config.asset_rid == "asset"
    assert not config.notification_configurations[0].HasField("appended_workbook_rid")
    assert not config.notification_configurations[0].HasField("mute_until")
    assert config.notification_configurations[0].notification_filters == []


def test_status_reads_batch_at_the_service_limit(checklist):
    """More than 10,000 assets are split into bounded requests without losing either response."""
    checklist._clients.checklist_execution.BatchGetChecklistLiveStatuses.side_effect = [
        api.BatchGetChecklistLiveStatusesResponse(
            checklist_live_statuses=[
                api.ChecklistLiveStatus(asset_rid="asset-0", initializing=api.StreamingChecklistInitializing())
            ]
        ),
        api.BatchGetChecklistLiveStatusesResponse(
            checklist_live_statuses=[
                api.ChecklistLiveStatus(asset_rid="asset-10000", failed=api.StreamingChecklistFailed())
            ]
        ),
    ]
    assets = [f"asset-{i}" for i in range(10_001)]
    statuses = checklist.get_streaming_status(assets)
    calls = checklist._clients.checklist_execution.BatchGetChecklistLiveStatuses.call_args_list
    assert [len(call.args[0].streaming_checklist_assets) for call in calls] == [10_000, 1]
    assert [config.asset_rid for call in calls for config in call.args[0].streaming_checklist_assets] == assets
    assert statuses["asset-0"].state is streaming.StreamingChecklistState.INITIALIZING
    assert statuses["asset-10000"].state is streaming.StreamingChecklistState.FAILED


def test_mixed_notification_destinations_use_defaults_without_warnings(checklist):
    """Objects and RIDs use default settings while configured destinations retain their options."""
    integration = Integration._from_proto(MagicMock(), integrations_pb2.Integration(rid="object"))
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        checklist.execute_streaming(
            ["asset"],
            notifications=[integration, "rid", streaming.StreamingNotificationConfig("configured", tags=["tag"])],
        )
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    assert [n.integration_rid for n in config.notification_configurations] == ["object", "rid", "configured"]
    assert [n.tags for n in config.notification_configurations] == [[], [], ["tag"]]
    for notification in config.notification_configurations[:2]:
        assert not notification.HasField("appended_workbook_rid")
        assert not notification.HasField("mute_until")
        assert notification.notification_filters == []


@pytest.mark.parametrize("kwargs", [{}, {"integration_rids": None}, {"notifications": []}])
def test_omitted_notification_destinations_do_not_warn(checklist, kwargs):
    """Omitted legacy inputs and empty canonical inputs disable notifications without warnings."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        checklist.execute_streaming(["asset"], **kwargs)
    request = checklist._clients.checklist_execution.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    config = request.asset_streaming_configurations[0]
    assert config.notification_configurations == []


def test_configuration_read_rejects_only_truncated_results(checklist):
    """Exactly 1,000 configurations still form a complete result unless the service signals truncation."""
    response = api.GetStreamingChecklistResponse()
    for i in range(1000):
        response.streaming_checklist.asset_streaming_configurations.add(asset_rid=str(i))
    checklist._clients.checklist_execution.GetStreamingChecklist.return_value = response
    assert len(checklist.get_streaming_configurations()) == 1000
    response.streaming_checklist.asset_streaming_configurations_truncated = True
    with pytest.raises(ValueError, match="1,000"):
        checklist.get_streaming_configurations()


@pytest.mark.parametrize(
    "assets", [[], ["a", "a"], [str(i) for i in range(1001)]], ids=["empty", "duplicate", "oversized"]
)
def test_configuration_changes_reject_invalid_asset_lists_before_writing(checklist, assets):
    """Invalid requests fail before any assets can change."""
    with pytest.raises(ValueError, match="asset"):
        checklist.execute_streaming(assets)
    with pytest.raises(ValueError, match="asset"):
        checklist.stop_streaming_for_assets(assets)
    assert not checklist._clients.checklist_execution.mock_calls


def test_configuration_writes_target_each_selected_asset(checklist):
    """Each selected asset gets the same options and only specified assets are stopped."""
    service = checklist._clients.checklist_execution
    checklist.execute_streaming(["a", "b"], notifications=["integration"])
    request = service.BatchCreateAssetStreamingConfigurations.call_args.args[0]
    assert request.checklist_rid == checklist.rid
    assert [
        (c.asset_rid, c.notification_configurations[0].integration_rid) for c in request.asset_streaming_configurations
    ] == [("a", "integration"), ("b", "integration")]
    checklist.stop_streaming_for_assets(["a"])
    service.BatchDeleteAssetStreamingConfigurations.assert_called_once_with(
        api.BatchDeleteAssetStreamingConfigurationsRequest(checklist_rid=checklist.rid, asset_rids=["a"])
    )


def test_asset_checklist_listing_follows_empty_pages(mock_clients):
    """Hidden checklists can leave an empty page with a continuation token."""
    rpc = mock_clients.checklist_execution.ListAssetStreamingChecklists
    rpc.side_effect = [
        api.ListAssetStreamingChecklistsResponse(next_page_token="next"),
        api.ListAssetStreamingChecklistsResponse(checklist_rids=["visible"]),
    ]
    assert NominalClient(mock_clients).list_streaming_checklists("asset") == ["visible"]
    assert [(call.args[0].asset_rid, call.args[0].page_token) for call in rpc.call_args_list] == [
        ("asset", ""),
        ("asset", "next"),
    ]


def test_get_checklist_keeps_the_commit_message_verbatim(mock_clients):
    """A loaded checklist exposes its version's message unchanged, including line breaks."""
    message = "Raise overheating limit\n\nsource: 4f2a9c1"
    mock_clients.checklist.GetChecklist.return_value = checklists_pb2.GetChecklistResponse(
        checklist=_versioned_checklist(message)
    )

    loaded = NominalClient(mock_clients).get_checklist("checklist")

    assert loaded.commit_message == message


def test_checklist_refresh_replaces_the_commit_message_in_place(mock_clients):
    """After someone else commits, refresh loads the new version's ID and message into the same instance."""
    loaded = Checklist._from_proto(mock_clients, _versioned_checklist("Initial checks", "first"))
    mock_clients.checklist.GetChecklist.return_value = checklists_pb2.GetChecklistResponse(
        checklist=_versioned_checklist("Raise limit", "second")
    )

    refreshed = loaded.refresh()

    assert refreshed is loaded
    assert (loaded.commit_id, loaded.commit_message) == ("second", "Raise limit")

    mock_clients.checklist.GetChecklist.assert_called_once_with(
        checklists_pb2.GetChecklistRequest(checklist_rid=loaded.rid)
    )


def test_review_loads_the_executed_checklist_version(mock_clients):
    """An older data review must keep pointing at the version that produced its checks."""
    review = data_review_pb2.DataReview()
    review.checklist_ref.rid = "checklist"
    review.checklist_ref.commit = "original"
    rpc = mock_clients.checklist.BatchGetChecklists
    rpc.return_value = checklists_pb2.BatchGetChecklistsResponse(checklists=[_versioned_checklist("First", "original")])

    loaded = DataReview._from_proto(mock_clients, review).get_checklist()

    assert loaded.commit_id == "original"
    rpc.assert_called_once_with(
        checklists_pb2.BatchGetChecklistsRequest(
            checklist_refs=[checklists_pb2.PinnedChecklistRef(checklist_rid="checklist", commit_id="original")]
        )
    )


def test_missing_review_version_never_falls_back_to_latest(mock_clients):
    """The batch endpoint omits unknown or inaccessible commits."""
    review = data_review_pb2.DataReview()
    review.checklist_ref.rid = "checklist"
    review.checklist_ref.commit = "missing"
    mock_clients.checklist.BatchGetChecklists.return_value = checklists_pb2.BatchGetChecklistsResponse()
    with pytest.raises(NominalNotFoundError, match="missing"):
        DataReview._from_proto(mock_clients, review).get_checklist()
    mock_clients.checklist.GetChecklist.assert_not_called()


def test_refresh_rejects_drafts_without_changing_the_loaded_version(mock_clients):
    """A draft response must not replace an already published snapshot."""
    loaded = Checklist._from_proto(mock_clients, _versioned_checklist("Published"))
    draft = _versioned_checklist("Draft", "draft")
    draft.metadata.is_published = False
    mock_clients.checklist.GetChecklist.return_value = checklists_pb2.GetChecklistResponse(checklist=draft)

    with pytest.raises(NominalChecklistNotPublishedError):
        loaded.refresh()

    assert (loaded.commit_id, loaded.commit_message) == ("commit", "Published")
