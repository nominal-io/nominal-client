from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Self, Sequence

from google.protobuf.timestamp_pb2 import Timestamp

from nominal.core._utils.api_tools import rid_from_instance_or_string
from nominal.core.integration import Integration
from nominal.core.workbook import Workbook
from nominal.protos.checklistexecutions.v1 import checklist_executions_pb2
from nominal.protos.datareview.v2 import data_review_pb2
from nominal.ts import IntegralNanosecondsDuration, _from_proto_duration


@dataclass(frozen=True, kw_only=True)
class StreamingNotificationConfig:
    """A notification destination and its settings for streaming checklist execution.

    Args:
        integration: Existing integration or its RID. Readback contains the RID.
        tags: Tags attached to notifications for this destination.
        workbook: Optional workbook or its RID to link from failure and recovery notifications.
            Readback contains the RID.
        mute_execution_errors: Suppress notifications about execution and channel-resolution errors.
        mute_until: Suppress all notifications until this timezone-aware deadline. ``None`` leaves
            notifications unmuted. Readback uses Python datetime's microsecond precision.
    """

    integration: Integration | str = field(kw_only=False)
    tags: Sequence[str] = ()
    workbook: Workbook | str | None = None
    mute_execution_errors: bool = False
    mute_until: datetime | None = None

    def _to_proto(self) -> data_review_pb2.NotificationConfiguration:
        mute_until = None
        if self.mute_until is not None:
            if self.mute_until.utcoffset() is None:
                raise ValueError("mute_until must include a timezone")
            mute_until = Timestamp()
            mute_until.FromDatetime(self.mute_until)
        return data_review_pb2.NotificationConfiguration(
            integration_rid=rid_from_instance_or_string(self.integration),
            tags=list(self.tags),
            appended_workbook_rid=None if self.workbook is None else rid_from_instance_or_string(self.workbook),
            notification_filters=[data_review_pb2.NotificationFilter.EXECUTION_ERROR]
            if self.mute_execution_errors
            else [],
            mute_until=mute_until,
        )

    @classmethod
    def _from_proto(cls, config: data_review_pb2.NotificationConfiguration) -> Self:
        return cls(
            integration=config.integration_rid,
            tags=tuple(config.tags),
            workbook=config.appended_workbook_rid if config.HasField("appended_workbook_rid") else None,
            mute_execution_errors=data_review_pb2.NotificationFilter.EXECUTION_ERROR in config.notification_filters,
            mute_until=config.mute_until.ToDatetime(UTC) if config.HasField("mute_until") else None,
        )


@dataclass(frozen=True)
class StreamingChecklistConfiguration:
    """Current streaming settings for one asset, returned by `Checklist.get_streaming_configurations`.

    Delays are integer nanoseconds and can be passed directly to `Checklist.execute_streaming`.
    Reapplying these settings replaces the asset's full configuration.
    """

    notifications: Sequence[StreamingNotificationConfig]
    evaluation_delay: IntegralNanosecondsDuration
    recovery_delay: IntegralNanosecondsDuration
    auto_create_events: bool

    @classmethod
    def _from_proto(cls, config: checklist_executions_pb2.AssetStreamingConfiguration) -> Self:
        return cls(
            notifications=tuple(StreamingNotificationConfig._from_proto(n) for n in config.notification_configurations),
            evaluation_delay=_from_proto_duration(config.evaluation_delay),
            recovery_delay=_from_proto_duration(config.recovery_delay),
            auto_create_events=config.auto_create_events,
        )


class StreamingChecklistState(str, Enum):
    """Lifecycle state of a checklist running against one asset."""

    RUNNING = "running"
    """Evaluating checks; individual checks may still fail or be skipped."""

    INITIALIZING = "initializing"
    """Preparing execution; check results are not yet available."""

    FAILED = "failed"
    """Execution failed unexpectedly."""


class StreamingCheckState(str, Enum):
    """Latest evaluation state of an individual check."""

    PASS = "pass"
    """The check is passing."""

    FAIL = "fail"
    """The check is failing."""

    INVALID = "invalid"
    """Evaluation failed, for example because the computation was too expensive."""

    SKIPPED = "skipped"
    """Not evaluated, for example because channels are unresolved or streaming features are unsupported."""


@dataclass(frozen=True)
class StreamingCheckStatus:
    """Latest result for a check; parameter_index is zero-based, or None for a non-parameterized check."""

    check_rid: str
    parameter_index: int | None
    state: StreamingCheckState

    @classmethod
    def _from_proto(cls, result: checklist_executions_pb2.CheckLiveStatus) -> Self:
        return cls(
            check_rid=result.check_rid,
            parameter_index=result.check_implementation_index
            if result.HasField("check_implementation_index")
            else None,
            state=StreamingCheckState(
                checklist_executions_pb2.CheckStatus.Name(result.check_status).removeprefix("CHECK_STATUS_").lower()
            ),
        )


@dataclass(frozen=True)
class StreamingChecklistStatus:
    """Live status for one asset, returned by `Checklist.get_streaming_status`.

    The executing commit and individual check results are available only while running.
    A running checklist can still contain failing, invalid, or skipped checks.
    """

    state: StreamingChecklistState
    commit_id: str | None
    checks: Sequence[StreamingCheckStatus]

    @classmethod
    def _from_proto(cls, status: checklist_executions_pb2.ChecklistLiveStatus) -> Self:
        state = StreamingChecklistState(status.WhichOneof("state"))
        if state is not StreamingChecklistState.RUNNING:
            return cls(state=state, commit_id=None, checks=())
        return cls(
            state=state,
            commit_id=status.running.commit_id,
            checks=tuple(StreamingCheckStatus._from_proto(c) for c in status.running.check_live_statuses),
        )
