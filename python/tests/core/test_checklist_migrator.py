from unittest.mock import MagicMock

import pytest

from nominal.core import Checklist
from nominal.experimental.migration.config.migration_data_config import MigrationDatasetConfig
from nominal.experimental.migration.config.migration_resources import MigrationResources
from nominal.experimental.migration.migration_runner import MigrationRunner
from nominal.experimental.migration.migration_state import MigrationState
from nominal.experimental.migration.migrator.checklist_migrator import ChecklistCopyOptions, ChecklistMigrator
from nominal.experimental.migration.migrator.context import MigrationContext
from nominal.experimental.migration.parallel_migration_runner import run_parallel_migration
from nominal.experimental.migration.resource_type import ResourceType
from nominal.protos.checklists.v1 import checklists_pb2 as api
from nominal.protos.compute.v1 import expressions_pb2
from nominal.protos.event.v2 import event_pb2
from nominal.protos.types import common_pb2


@pytest.fixture
def source() -> Checklist:
    clients = MagicMock()
    definition = api.Checklist(
        rid="ri.scout.test.checklist.00000001-0000-0000-0000-000000000000",
        metadata=api.ChecklistMetadata(
            title="Inspection", is_published=True, labels=["flight"], assignee_rid="source-user-rid"
        ),
    )
    definition.commit.message = "Check pressure"
    definition.entries.add(check=api.Check(rid="manual", title="Inspect", priority=common_pb2.P1))
    check = definition.entries.add().check
    check.rid = "automatic"
    check.check_lineage_rid = "ri.scout.test.check-lineage.00000000-0000-0000-0000-000000000001"
    check.auto_generated_title = "Pressure"
    check.priority = common_pb2.P0
    check.generated_event_type = event_pb2.FLAG
    check.generated_event_labels.append("limit")
    condition = check.condition.num_ranges
    condition.operator = api.THRESHOLD_OPERATOR_GREATER_THAN
    condition.ranges.variable_name = "failure"
    condition.variables["failure"].checklist_variable = "a"
    variable = definition.variables.add(name="a")
    variable.compute_expression.python.expression = "(x > 3).ranges()"
    node = variable.value.compute_node
    node.context.variables["x"].series.channel = "pressure"
    threshold = node.series_node.ranges.numeric_threshold
    threshold.input.reference.variable_name = "x"
    threshold.comparison = expressions_pb2.COMPARISON_OPERATION_GREATER_THAN
    threshold.threshold.literal = 3
    clients.checklist.GetChecklist.return_value = api.GetChecklistResponse(checklist=definition)
    return Checklist._from_proto(clients, definition)


@pytest.fixture
def destination() -> MagicMock:
    client = MagicMock()
    client._clients.workspace_rid = "workspace"
    client.get_workspace.return_value.rid = "workspace"
    client.get_user.return_value.rid = "creating-user"
    created = api.Checklist(rid="destination", metadata=api.ChecklistMetadata(is_published=True))
    created.commit.id = "created"
    client._clients.checklist.CreateChecklist.return_value = api.CreateChecklistResponse(checklist=created)
    return client


def test_copy_checklist_definition(source, destination):
    """Copy manual and automatic checks with lineage, bindings and editable source, omitting check RIDs."""
    ctx = MigrationContext(
        destination_client=destination, migration_state=MigrationState(), added_labels=("flight", "new")
    )
    definition = source._clients.checklist.GetChecklist.return_value.checklist
    definition.metadata.title = "Revised inspection"
    result = ChecklistMigrator(ctx).copy_from(source)

    request = destination._clients.checklist.CreateChecklist.call_args.args[0]
    assert request.workspace_rid == "workspace"
    assert request.checklist_metadata.title == "Revised inspection"
    assert request.checklist_metadata.labels == ["flight", "new"]
    assert request.commit_message == "Check pressure"
    manual, automatic = request.checks
    assert manual == api.CheckInput(title="Inspect", priority=common_pb2.P1)
    original = definition.entries[1].check
    assert automatic.check_lineage_rid == original.check_lineage_rid
    assert automatic.auto_generated_title == "Pressure"
    assert automatic.generated_event_type == event_pb2.FLAG
    assert automatic.generated_event_labels == ["limit"]
    assert automatic.condition == original.condition
    assert request.variables == definition.variables
    assert result.commit_id == "created"
    assert result._clients is destination._clients
    assert ctx.migration_state.get_mapped_rid(ResourceType.CHECKLIST, source.rid) == "destination"


def test_copy_honors_empty_overrides(source, destination):
    """Explicit empty collections clear source content while migration-wide labels still apply."""
    ctx = MigrationContext(destination_client=destination, migration_state=MigrationState(), added_labels=("new",))
    options = ChecklistCopyOptions(new_checks=[], new_checklist_variables=[], new_labels=[], new_commit_message="")
    ChecklistMigrator(ctx).copy_from(source, options)

    request = destination._clients.checklist.CreateChecklist.call_args.args[0]
    assert not request.checks
    assert not request.variables
    assert request.checklist_metadata.labels == ["new"]
    assert request.commit_message == ""


def test_source_only_dry_run(source):
    """A dry run can inspect the definition and record a placeholder without a destination."""
    ctx = MigrationContext(destination_client=None, migration_state=MigrationState(), dry_run=True)
    assert ChecklistMigrator(ctx).copy_from(source) is source
    assert ctx.migration_state.get_mapped_rid(ResourceType.CHECKLIST, source.rid) == source.rid


@pytest.mark.parametrize(
    ("mapping", "override", "expected"),
    [
        ({"source-user-rid": "dest-user-rid"}, None, "dest-user-rid"),
        ({"other-user-rid": "dest-user-rid"}, None, "creating-user"),
        ({"source-user-rid": "dest-user-rid"}, "override-user-rid", "override-user-rid"),
    ],
)
def test_checklist_assignee(source, destination, mapping, override, expected) -> None:
    """An explicit assignee takes precedence over a mapped user, then the creating user."""
    ctx = MigrationContext(destination_client=destination, migration_state=MigrationState(), user_rid_mapping=mapping)
    ChecklistMigrator(ctx).copy_from(source, ChecklistCopyOptions(new_assignee_rid=override))

    request = destination._clients.checklist.CreateChecklist.call_args.args[0]
    assert request.checklist_metadata.assignee_rid == expected


def test_parallel_migration_passes_user_rid_mapping_to_context(tmp_path, source, destination) -> None:
    """The CLI's parallel runner passes assignee mapping through to the destination request."""
    runner = MigrationRunner(
        migration_resources=MigrationResources(
            source_assets={},
            source_standalone_templates=[],
            source_standalone_checklists=[source],
        ),
        dataset_config=MigrationDatasetConfig(include_dataset_files=False, preserve_dataset_uuid=True),
        destination_client=destination,
        user_rid_mapping={"source-user-rid": "dest-user-rid"},
        migration_state_path=tmp_path / "state.json",
    )

    run_parallel_migration(runner, max_workers=1)

    request = destination._clients.checklist.CreateChecklist.call_args.args[0]
    assert request.checklist_metadata.assignee_rid == "dest-user-rid"
