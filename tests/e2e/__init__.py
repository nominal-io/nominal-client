import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from nominal.core import NominalClient
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core.dataset import Dataset
from nominal.protos.datasets.v1 import datasets_pb2

POLL_INTERVAL = timedelta(seconds=0.1)
"""Default polling interval for `poll_until_ingestion_completed` calls in e2e tests."""


def create_legacy_dataset(client: NominalClient, name: str, description: str | None = None) -> Dataset:
    """Create a LEGACY-backed dataset, for tests that ingest a file but are not about the backing type.

    The environment default backing can take two minutes to ingest a ten-row file, where LEGACY takes
    seconds. Tests that need the default backing get their datasets from the `default_backed_datasets`
    fixture instead.
    """
    clients = client._clients
    request = datasets_pb2.CreateDatasetRequest(
        dataset=datasets_pb2.Dataset(
            name=name, description=description, backing_type=datasets_pb2.DATASET_BACKING_TYPE_LEGACY
        ),
        workspace_rid=clients.resolve_default_workspace_rid(),
    )
    with translate_grpc_errors():
        response = clients.datasets.CreateDataset(request)
    return Dataset._from_proto(clients, response.dataset)


@dataclass(frozen=True)
class DefaultBackedDatasets:
    """The ingested datasets the `default_backed_datasets` fixture provides."""

    two_files: Dataset
    vehicle_a: Dataset
    vehicle_b: Dataset
    mixed_vehicles: Dataset


def _create_random_start_end() -> tuple[datetime, datetime]:
    random_epoch_start = int(datetime(2020, 1, 1).timestamp())
    random_epoch_end = int(datetime(2025, 1, 1).timestamp())
    epoch_start = random.randint(random_epoch_start, random_epoch_end)
    start = datetime.fromtimestamp(epoch_start)
    end = start + timedelta(hours=1)
    return start, end
