"""Dataset service operations shared by SDK resources."""

from __future__ import annotations

import logging
from typing import Iterable, Iterator

from nominal._utils.iterator_tools import batched
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.protos.datasets.v1 import datasets_pb2, datasets_pb2_grpc

logger = logging.getLogger(__name__)

_MAX_BATCH_RIDS = 1000


def _get_datasets(
    client: datasets_pb2_grpc.DatasetServiceStub, dataset_rids: Iterable[str]
) -> Iterator[datasets_pb2.Dataset]:
    """Fetch unique datasets in bounded batches, omitting missing or unreadable RIDs."""
    unique_rids = dict.fromkeys(dataset_rids)
    if len(unique_rids) > _MAX_BATCH_RIDS:
        logger.warning("Fetching %d unique dataset RIDs in batches of up to %d.", len(unique_rids), _MAX_BATCH_RIDS)
    for rids in batched(unique_rids, _MAX_BATCH_RIDS):
        with translate_grpc_errors():
            response = client.BatchGetDatasets(datasets_pb2.BatchGetDatasetsRequest(dataset_rids=rids))
        yield from response.datasets


def _get_dataset(client: datasets_pb2_grpc.DatasetServiceStub, dataset_rid: str) -> datasets_pb2.Dataset:
    datasets = list(_get_datasets(client, [dataset_rid]))
    if not datasets:
        raise ValueError(f"dataset {dataset_rid!r} not found")
    if len(datasets) > 1:
        raise ValueError(f"expected exactly one dataset, got {len(datasets)}")
    return datasets[0]


def _archive_dataset(client: datasets_pb2_grpc.DatasetServiceStub, dataset_rid: str) -> None:
    with translate_grpc_errors():
        client.ArchiveDataset(datasets_pb2.ArchiveDatasetRequest(dataset_rid=dataset_rid))
