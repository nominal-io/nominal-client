from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from nominal.core.asset import Asset
from nominal.core.checklist import Checklist
from nominal.core.dataset import Dataset
from nominal.core.video import Video
from nominal.core.workbook_template import WorkbookTemplate


@dataclass(frozen=True)
class AssetResources:
    asset: Asset
    source_workbook_templates: Sequence[WorkbookTemplate]
    source_workbook_rids: frozenset[str] | None = None


@dataclass(frozen=True)
class MigrationResources:
    source_assets: Mapping[str, AssetResources]
    source_standalone_templates: Sequence[WorkbookTemplate]
    source_standalone_checklists: Sequence[Checklist] = ()
    source_standalone_datasets: Sequence[Dataset] = ()
    source_standalone_videos: Sequence[Video] = ()
