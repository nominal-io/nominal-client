"""Standalone videos: videos migrated without an asset, listed under `standalone_video_rids`."""

from __future__ import annotations

from pathlib import Path
from typing import Callable
from unittest.mock import MagicMock, patch

import click
import pytest
import yaml
from click.testing import CliRunner

from nominal.core import NominalClient, Video
from nominal.experimental.migration import migration_cli
from nominal.experimental.migration.config.migration_data_config import AssetInclusionConfig, MigrationDatasetConfig
from nominal.experimental.migration.config.migration_resources import MigrationResources
from nominal.experimental.migration.migration_runner import MigrationRunner
from nominal.experimental.migration.migrator.video_migrator import VideoMigrator
from nominal.experimental.migration.parallel_migration_runner import run_parallel_migration


def _write_config(tmp_path: Path, **extra: object) -> Path:
    config_path = tmp_path / "migration.yml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "migration": {
                    "name": "standalone-videos",
                    "include_dataset_files": False,
                    "preserve_dataset_uuid": True,
                    **extra,
                }
            }
        ),
        encoding="utf-8",
    )
    return config_path


def test_config_loads_standalone_videos_from_source(tmp_path: Path) -> None:
    """Standalone videos are fetched in one batch, kept in config order, and archived ones are skipped."""
    source_client = MagicMock()
    source_client.get_videos.return_value = [
        MagicMock(rid="vid-b", is_archived=False),
        MagicMock(rid="vid-archived", is_archived=True),
        MagicMock(rid="vid-a", is_archived=False),
    ]
    config_path = _write_config(tmp_path, standalone_video_rids=["vid-a", "vid-archived", "vid-b"])

    _, resources, *_ = migration_cli._load_migration_config(source_client, config_path)

    assert [video.rid for video in resources.source_standalone_videos] == ["vid-a", "vid-b"]
    source_client.get_videos.assert_called_once_with(["vid-a", "vid-archived", "vid-b"])


def test_config_ignores_standalone_videos_when_video_is_excluded(tmp_path: Path) -> None:
    """With `include_video: false`, listed videos are not resolved, so an unreadable one cannot block the copy."""
    source_client = MagicMock()
    config_path = _write_config(tmp_path, include_video=False, standalone_video_rids=["vid-unreadable"])

    _, resources, *_ = migration_cli._load_migration_config(source_client, config_path)

    assert resources.source_standalone_videos == []
    source_client.get_videos.assert_not_called()


@pytest.mark.parametrize("rids", ["vid-a", [""], [1]], ids=["string", "empty-string", "non-string"])
def test_config_rejects_malformed_standalone_video_rids(tmp_path: Path, rids: object) -> None:
    """standalone_video_rids must be a list of non-empty strings."""
    config_path = _write_config(tmp_path, standalone_video_rids=rids)

    with pytest.raises(click.UsageError, match="standalone_video_rids"):
        migration_cli._load_migration_config(MagicMock(), config_path)


def test_config_reports_missing_standalone_video(tmp_path: Path) -> None:
    """A standalone video RID the source cannot resolve is a usage error naming that RID."""
    source_client = MagicMock()
    source_client.get_videos.return_value = [MagicMock(rid="vid-found", is_archived=False)]
    config_path = _write_config(tmp_path, standalone_video_rids=["vid-found", "vid-missing"])

    with pytest.raises(click.UsageError, match="vid-missing"):
        migration_cli._load_migration_config(source_client, config_path)


def _run_sequential(runner: MigrationRunner) -> None:
    runner.run_migration()


def _run_parallel(runner: MigrationRunner) -> None:
    run_parallel_migration(runner, max_workers=2)


@pytest.mark.parametrize("run", [_run_sequential, _run_parallel], ids=["sequential", "parallel"])
@pytest.mark.parametrize(("include_video", "expected_rids"), [(True, ["vid-a", "vid-b"]), (False, [])])
def test_runners_copy_standalone_videos_only_when_video_is_included(
    tmp_path: Path, run: Callable[[MigrationRunner], None], include_video: bool, expected_rids: list[str]
) -> None:
    """Both runners copy each standalone video, and `include_video: false` turns standalone videos off too."""
    runner = MigrationRunner(
        migration_resources=MigrationResources(
            source_assets={},
            source_standalone_templates=[],
            source_standalone_videos=[MagicMock(rid="vid-a"), MagicMock(rid="vid-b")],
        ),
        dataset_config=MigrationDatasetConfig(preserve_dataset_uuid=True, include_dataset_files=False),
        destination_client=MagicMock(),
        asset_inclusion_config=AssetInclusionConfig(include_video=include_video),
        migration_state_path=tmp_path / "state.json",
    )

    with patch.object(VideoMigrator, "copy_from") as copy_from:
        run(runner)

    assert sorted(call.args[0].rid for call in copy_from.call_args_list) == expected_rids


def test_prep_lists_orphaned_videos_as_standalone_videos(tmp_path: Path) -> None:
    """`nom migrate prep` lists videos with no scope on a non-archived asset as standalone videos."""
    scoped = MagicMock(spec=Video, rid="vid-scoped")
    orphans = [MagicMock(spec=Video, rid="vid-orphan-b"), MagicMock(spec=Video, rid="vid-orphan-a")]
    asset = MagicMock(rid="asset")
    asset.list_data_scopes.return_value = [("scope", scoped)]
    client = MagicMock()
    client.search_runs.return_value = []
    client.search_workbooks.return_value = []
    client.search_assets.return_value = [asset]
    client.get_asset.return_value = asset
    client.search_datasets.return_value = []
    client.search_videos.return_value = [scoped, *orphans]
    client.search_workbook_templates.return_value = []
    client.list_streaming_checklists.return_value = []
    client.search_containerized_extractors.return_value = []
    output_path = tmp_path / "migration.yml"

    with patch.object(NominalClient, "from_profile", return_value=client):
        result = CliRunner().invoke(
            migration_cli.migrate_cmd,
            ["prep", "--profile", "source", "--name", "prep", "--output", str(output_path)],
            catch_exceptions=False,
        )

    assert result.exit_code == 0, result.output
    migration = yaml.safe_load(output_path.read_text(encoding="utf-8"))["migration"]
    assert migration["standalone_video_rids"] == ["vid-orphan-a", "vid-orphan-b"]
