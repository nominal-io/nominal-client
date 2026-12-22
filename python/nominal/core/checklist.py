from __future__ import annotations

import warnings
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Mapping, Self, Sequence

from nominal._utils.iterator_tools import batched
from nominal.core import _display
from nominal.core import run as core_run
from nominal.core._utils.api_tools import HasRid, RefreshableGrpcMixin, rid_from_instance_or_string
from nominal.core._utils.frontend_urls import checklist_preview_url, checklist_url
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.asset import Asset
from nominal.core.data_review import DataReview, _get_data_review
from nominal.core.integration import Integration
from nominal.core.streaming_checklist import (
    StreamingChecklistConfiguration,
    StreamingChecklistStatus,
    StreamingNotificationConfig,
)
from nominal.exceptions import NominalChecklistNotPublishedError
from nominal.protos.checklistexecutions.v1 import checklist_executions_pb2
from nominal.protos.checklists.v1 import checklists_pb2
from nominal.protos.datareview.v2 import data_review_pb2
from nominal.protos.types import common_pb2
from nominal.ts import IntegralNanosecondsDuration, _to_proto_duration

_LIVE_STATUS_BATCH_SIZE = 10_000


def _get_checklist(clients: DataReview._Clients, rid: str) -> checklists_pb2.Checklist:
    request = checklists_pb2.GetChecklistRequest(checklist_rid=rid)
    with translate_grpc_errors():
        return clients.checklist.GetChecklist(request).checklist


def _streaming_asset_rids(assets: Sequence[Asset | str]) -> list[str]:
    """Keep each configuration change in one request."""
    if not 1 <= len(assets) <= 1_000:
        raise ValueError("Supply between 1 and 1,000 assets per request")
    rids = [rid_from_instance_or_string(asset) for asset in assets]
    if len(set(rids)) != len(rids):
        raise ValueError("Supply each asset only once")
    return rids


@dataclass(frozen=True)
class Checklist(HasRid, RefreshableGrpcMixin[checklists_pb2.Checklist]):
    """A set of checks that can evaluate a run or monitor streaming asset data."""

    rid: str
    name: str
    description: str
    properties: Mapping[str, str]
    labels: Sequence[str]
    _clients: DataReview._Clients = field(repr=False)
    author_rid: str | None = field(default=None, repr=False)
    commit_id: str | None = None
    """Loaded version ID; pass explicitly to execution to pin a review. None for unloaded manual instances."""

    asset_type_rids: Sequence[str] = ()
    """RIDs of the asset types associated with this checklist."""

    commit_message: str | None = None
    """Message written when the loaded version was committed. None for unloaded manual instances."""

    @classmethod
    def _from_proto(
        cls,
        clients: DataReview._Clients,
        checklist: checklists_pb2.Checklist,
    ) -> Self:
        # TODO(ritwikdixit): support draft checklists with VCS
        if not checklist.metadata.is_published:
            raise NominalChecklistNotPublishedError(
                f"cannot get checklist {checklist.rid!r}: this version has not been published"
            )

        return cls(
            rid=checklist.rid,
            name=checklist.metadata.title,
            description=checklist.metadata.description,
            properties=dict(checklist.metadata.properties),
            labels=list(checklist.metadata.labels),
            _clients=clients,
            author_rid=checklist.metadata.author_rid,
            commit_id=checklist.commit.id,
            asset_type_rids=tuple(checklist.metadata.asset_type_rids),
            commit_message=checklist.commit.message,
        )

    @_display.card
    def _repr_html_(self) -> str | None:
        return _display.render(
            kind="Checklist",
            title=self.name,
            fallback=repr(self),
            fields=[
                ("RID", _display.identifier(self.rid)),
                ("Description", _display.escape(self.description) if self.description else None),
                ("Commit", _display.identifier(self.commit_id) if self.commit_id else None),
                ("Commit message", _display.multiline(self.commit_message) if self.commit_message else None),
                ("Labels", _display.labels(self.labels) if self.labels else None),
            ],
            properties=self.properties,
            url=lambda: self.nominal_url,
        )

    def _get_latest_api(self) -> checklists_pb2.Checklist:
        return _get_checklist(self._clients, self.rid)

    def execute(self, run: core_run.Run | str, commit: str | None = None) -> DataReview:
        """Execute a checklist against a run.

        Args:
            run: Run (or its rid) to execute the checklist against
            commit: Commit hash of the version of the checklist to run, or None for the latest version

        Returns:
            Created datareview for the checklist execution
        """
        run_rid = rid_from_instance_or_string(run)

        request = data_review_pb2.BatchInitiateRequest(
            requests=[data_review_pb2.CreateDataReviewRequest(checklist_rid=self.rid, run_rid=run_rid, commit=commit)],
        )
        with translate_grpc_errors():
            response = self._clients.datareview.BatchInitiate(request)
        if len(response.rids) != 1:
            raise RuntimeError(f"Expected exactly one response from BatchInitiate, received {len(response.rids)}")

        return DataReview._from_proto(self._clients, _get_data_review(self._clients, response.rids[0]))

    def execute_streaming(
        self,
        assets: Sequence[Asset | str],
        integration_rids: Sequence[str] | None = None,
        *,
        notifications: Sequence[Integration | str | StreamingNotificationConfig] | None = None,
        evaluation_delay: timedelta | IntegralNanosecondsDuration = timedelta(),
        recovery_delay: timedelta | IntegralNanosecondsDuration = timedelta(seconds=15),
        auto_create_events: bool = False,
    ) -> None:
        """Start streaming or replace the streaming settings for the specified assets.

        Settings for other assets are unchanged. Returning means the request was accepted;
        use `get_streaming_status` to inspect execution. It does not confirm notification delivery.

        Args:
            assets: Between 1 and 1,000 distinct assets or their RIDs.
            integration_rids: Notification integration RIDs with default settings. Existing positional
                and keyword calls remain supported but emit a deprecation warning. Pass these RIDs
                through ``notifications`` instead.
            notifications: Integrations or their RIDs, optionally wrapped in `StreamingNotificationConfig`
                for tags, workbook links, and mute settings. Cannot be combined
                with ``integration_rids``. Omitting both arguments or passing an empty list disables notifications.
            evaluation_delay: Delay evaluation to accommodate late-arriving data, as a timedelta or integer nanoseconds.
            recovery_delay: Minimum time before a failing check can recover, as a timedelta or integer nanoseconds.
                Must be at least 15 seconds.
            auto_create_events: Create events when checks fail and update them when checks recover.

        Raises:
            ValueError: The asset count is outside 1–1,000, an asset appears twice, both notification
                arguments are supplied, or a mute deadline lacks a timezone.

        Note:
            This replaces all streaming settings for the specified assets, including existing notification
            destinations. Read `get_streaming_configurations` first to preserve settings when changing them.
        """
        if integration_rids is not None and notifications is not None:
            raise ValueError("Supply either integration_rids or notifications, not both")
        if integration_rids is not None:
            warnings.warn(
                "integration_rids is deprecated; pass integrations or their RIDs through notifications instead",
                UserWarning,
                stacklevel=2,
            )
        asset_rids = _streaming_asset_rids(assets)
        if notifications is None:
            notifications = integration_rids or ()
        destinations = [
            (n if isinstance(n, StreamingNotificationConfig) else StreamingNotificationConfig(n))._to_proto()
            for n in notifications
        ]
        evaluation = _to_proto_duration(evaluation_delay, common_pb2.Duration)
        recovery = _to_proto_duration(recovery_delay, common_pb2.Duration)
        request = checklist_executions_pb2.BatchCreateAssetStreamingConfigurationsRequest(
            checklist_rid=self.rid,
            asset_streaming_configurations=[
                checklist_executions_pb2.AssetStreamingConfiguration(
                    asset_rid=rid,
                    notification_configurations=destinations,
                    evaluation_delay=evaluation,
                    recovery_delay=recovery,
                    auto_create_events=auto_create_events,
                )
                for rid in asset_rids
            ],
        )
        with translate_grpc_errors():
            self._clients.checklist_execution.BatchCreateAssetStreamingConfigurations(request)

    def get_streaming_configurations(self) -> Mapping[str, StreamingChecklistConfiguration]:
        """Fetch streaming settings keyed by asset RID.

        Notification destinations and workbooks are returned as RIDs without fetching those resources.
        A checklist with no streaming configuration raises the service's not-found error.

        Raises:
            ValueError: The checklist runs on more than 1,000 assets. The service cannot return
                all configurations, so this method raises instead of returning a partial mapping.
        """
        request = checklist_executions_pb2.GetStreamingChecklistRequest(checklist_rid=self.rid)
        with translate_grpc_errors():
            info = self._clients.checklist_execution.GetStreamingChecklist(request).streaming_checklist
        if info.asset_streaming_configurations_truncated:
            raise ValueError("Cannot retrieve all streaming configurations for a checklist with more than 1,000 assets")
        return {
            config.asset_rid: StreamingChecklistConfiguration._from_proto(config)
            for config in info.asset_streaming_configurations
        }

    def get_streaming_status(self, assets: Sequence[Asset | str]) -> Mapping[str, StreamingChecklistStatus]:
        """Fetch live status and check results keyed by asset RID.

        Args:
            assets: Assets or their RIDs already configured to stream this checklist. An asset without
                a streaming configuration causes the request to fail. An empty sequence returns an empty mapping.

        Returns:
            Status for each returned asset, including the executing commit when running.

        Raises:
            ValueError: The service returns a lifecycle or check-status variant unknown to the
                installed generated bindings. Upgrade the SDK to read newer status variants.

        Note:
            Large reads use multiple requests and are not an atomic snapshot. If any request fails,
            the method raises without returning partial results.
        """
        statuses: dict[str, StreamingChecklistStatus] = {}
        for asset_batch in batched(assets, _LIVE_STATUS_BATCH_SIZE):
            request = checklist_executions_pb2.BatchGetChecklistLiveStatusesRequest(
                streaming_checklist_assets=[
                    checklist_executions_pb2.StreamingChecklistAsset(
                        asset_rid=rid_from_instance_or_string(asset), checklist_rid=self.rid
                    )
                    for asset in asset_batch
                ]
            )
            with translate_grpc_errors():
                response = self._clients.checklist_execution.BatchGetChecklistLiveStatuses(request)
            statuses.update(
                (result.asset_rid, StreamingChecklistStatus._from_proto(result))
                for result in response.checklist_live_statuses
            )
        return statuses

    def stop_streaming(self) -> None:
        """Stop the checklist on all assets."""
        request = checklist_executions_pb2.DeleteStreamingChecklistRequest(checklist_rid=self.rid)
        with translate_grpc_errors():
            self._clients.checklist_execution.DeleteStreamingChecklist(request)

    def stop_streaming_for_assets(self, assets: Sequence[Asset | str]) -> None:
        """Stop the checklist for the given assets.

        Args:
            assets: Between 1 and 1,000 distinct assets or their RIDs.

        Raises:
            ValueError: The asset count is outside 1–1,000 or an asset appears twice.
        """
        request = checklist_executions_pb2.BatchDeleteAssetStreamingConfigurationsRequest(
            checklist_rid=self.rid, asset_rids=_streaming_asset_rids(assets)
        )
        with translate_grpc_errors():
            self._clients.checklist_execution.BatchDeleteAssetStreamingConfigurations(request)

    def reload_streaming(self) -> None:
        """Reload the checklist."""
        request = checklist_executions_pb2.ReloadStreamingChecklistRequest(checklist_rid=self.rid)
        with translate_grpc_errors():
            self._clients.checklist_execution.ReloadStreamingChecklist(request)

    def archive(self) -> None:
        """Archive this checklist.
        Archived checklists are not deleted, but are hidden from the UI.
        """
        request = checklists_pb2.ArchiveChecklistsRequest(checklist_rids=[self.rid])
        with translate_grpc_errors():
            self._clients.checklist.ArchiveChecklists(request)

    def unarchive(self) -> None:
        """Unarchive this checklist, allowing it to be viewed in the UI."""
        request = checklists_pb2.UnarchiveChecklistsRequest(checklist_rids=[self.rid])
        with translate_grpc_errors():
            self._clients.checklist.UnarchiveChecklists(request)

    @property
    def nominal_url(self) -> str:
        """Returns a link to the page for this checklist in the Nominal app"""
        return checklist_url(self._clients, self.rid)

    def preview_for_run_url(self, run: core_run.Run | str) -> str:
        """Returns a link to the page for previewing this checklist on a given run in the Nominal app"""
        run_rid = rid_from_instance_or_string(run)
        return checklist_preview_url(self._clients, self.rid, run_rid)
