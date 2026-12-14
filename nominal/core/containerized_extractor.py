"""v2 (Nominal-hosted) containerized extractors (nominal.ingest.v2).

A containerized extractor runs a container image that Nominal hosts in its own registry. The extractor
carries identity (name/description/archived); its execution contract — inputs, parameters, output format,
timestamp metadata — lives on the container images registered against it (see `nominal.core.container_image`),
exactly one of which is active.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Protocol, Self, Sequence, TypeAlias

from nominal import ts
from nominal.core._utils.api_tools import (
    HasRid,
    RefreshableGrpcMixin,
    label_update,
    rid_from_instance_or_string,
)
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.multipart import upload_multipart_file
from nominal.core._utils.pagination_tools import search_containerized_extractors_paginated
from nominal.core._utils.properties import property_update
from nominal.core.container_image import (
    REGISTERABLE_OUTPUT_FORMATS,
    ContainerImage,
    ContainerImageStatus,
    ContainerResources,
    ExitCodeMapping,
    FileExtractionInput,
    FileExtractionParameter,
    FileOutputFormat,
    TimestampMetadata,
    _search_container_images,
)
from nominal.exceptions import NominalContainerImageError
from nominal.protos.ingest.v2 import containerized_extractor_pb2, containerized_extractor_pb2_grpc
from nominal.protos.registry.v2 import registry_pb2
from nominal.protos.uploads.v1 import uploads_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC

ExtractorArgument: TypeAlias = str | bool | int | float
"""A Python scalar accepted as a containerized extractor ingest argument."""


@dataclass(frozen=True)
class ContainerizedExtractor(HasRid, RefreshableGrpcMixin[containerized_extractor_pb2.ContainerizedExtractor]):
    """A v2 (Nominal-hosted) containerized extractor (nominal.ingest.v2)."""

    rid: str
    name: str
    description: str | None
    is_archived: bool
    active_image: ContainerImage | None
    created_at: IntegralNanosecondsUTC
    labels: Sequence[str]
    properties: Mapping[str, str]
    _workspace_rid: str = field(repr=False)
    _clients: _Clients = field(repr=False)

    class _Clients(ContainerImage._Clients, Protocol):
        @property
        def containerized_extractor(self) -> containerized_extractor_pb2_grpc.ContainerizedExtractorServiceStub: ...
        @property
        def upload(self) -> uploads_pb2_grpc.UploadServiceStub: ...

    def _get_latest_api(self) -> containerized_extractor_pb2.ContainerizedExtractor:
        return _get_containerized_extractor_proto(self._clients, self.rid, workspace_rid=self._workspace_rid)

    def update(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        is_archived: bool | None = None,
        active_container_image: ContainerImage | str | None = None,
        labels: Iterable[str] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> Self:
        """Update the extractor in-place.

        Args:
            name: New name of the extractor.
            description: New description of the extractor.
            is_archived: New archived state of the extractor.
            active_container_image: Registered container image the extractor should run.
            labels: Labels replacing the existing ones. An empty sequence clears them.
            properties: Key-value properties replacing the existing ones. An empty mapping clears them.

        Returns:
            This instance, refreshed with the updated values.

        Note:
            Arguments left as None are omitted and the corresponding fields are unchanged. Name and
            description cannot be cleared. Labels and properties are replaced rather than appended;
            merge them before calling to retain existing values.
        """
        image_rid = None if active_container_image is None else rid_from_instance_or_string(active_container_image)
        request = containerized_extractor_pb2.UpdateContainerizedExtractorRequest(
            rid=self.rid,
            workspace_rid=self._workspace_rid,
            name=name,
            description=description,
            is_archived=is_archived,
            active_container_image_rid=image_rid,
            labels=label_update(labels),
            properties=property_update(properties),
        )
        with translate_grpc_errors():
            response = self._clients.containerized_extractor.UpdateContainerizedExtractor(request)
        return self._refresh_from_api(response.extractor)

    def archive(self) -> None:
        """Archive this extractor.

        Archived extractors are hidden from search by default and reject new ingests.
        """
        self.update(is_archived=True)

    def unarchive(self) -> None:
        """Unarchive this extractor, making it available for searching and ingesting once more."""
        self.update(is_archived=False)

    def set_active_image(self, image: ContainerImage | str, *, poll_until_ready: bool = True) -> Self:
        """Select the container image this extractor runs when ingesting.

        Args:
            image: Image (or RID of one) to activate. Must be registered against this extractor.
            poll_until_ready: If true, block until the image has finished processing before activating
                it. If false, raise immediately if the image is not READY.

        Returns:
            This instance, refreshed with the newly activated image.

        Raises:
            NominalContainerImageError: If the image is not READY (or, when polling, reaches a state
                from which it cannot become READY).
        """
        if isinstance(image, str):
            with translate_grpc_errors():
                response = self._clients.registry.GetImage(
                    registry_pb2.GetImageRequest(rid=image, workspace_rid=self._workspace_rid)
                )
            image = ContainerImage._from_proto(self._clients, self._workspace_rid, response.image)
        else:
            image.refresh()

        if poll_until_ready:
            image.poll_until_ready()
        elif image.status is not ContainerImageStatus.READY:
            raise NominalContainerImageError(
                f"Cannot activate container image {image.rid!r} (tag {image.tag!r}): status is "
                f"{image.status.name}, not READY. Pass poll_until_ready=True to wait for it."
            )

        return self.update(active_container_image=image)

    def _require_active_image(self) -> ContainerImage:
        if self.active_image is None:
            raise ValueError(f"Extractor {self.name!r} has no active container image; register and activate one first.")
        return self.active_image

    def register_image(
        self,
        tarball: Path | str,
        *,
        tag: str,
        inputs: Sequence[FileExtractionInput],
        default_timestamp_column: str,
        default_timestamp_type: ts._AnyTimestampType,
        output_format: FileOutputFormat = FileOutputFormat.PARQUET,
        parameters: Sequence[FileExtractionParameter] = (),
        exit_code_mappings: Sequence[ExitCodeMapping] = (),
        resources: ContainerResources | None = None,
    ) -> ContainerImage:
        """Upload a `docker save` tarball and register it as a container image for this extractor.

        Registering attaches the image to this extractor in Nominal's registry, but does not change
        which image the extractor runs: the new image must be activated with `set_active_image`.
        This extractor instance is unmodified. Tags are immutable — registering an already-registered
        tag raises `NominalAlreadyExistsError`.

        Nominal runs extractor images on amd64, so build with `--platform linux/amd64`. Registration
        does not check the tarball's architecture: an arm64 image (the default on Apple Silicon)
        registers and activates, then fails at ingest with an exec format error.

        Args:
            tarball: Path to a `docker save` tarball of the extractor image, built for linux/amd64.
            tag: Tag to register the image under.
            inputs: Input files the extractor consumes.
            default_timestamp_column: Name of the column containing timestamp data in the extractor's
                output files, when no more specific timestamp metadata applies — see
                `default_timestamp_type`.
            default_timestamp_type: How timestamps in that column are interpreted. Together with
                `default_timestamp_column`, stored as the image's `default_timestamp_metadata` — the
                fallback timestamp encoding for data ingested through this extractor; required at
                registration even when every ingest overrides it. See
                `ContainerImage.default_timestamp_metadata` for the full resolution order.
            output_format: File format the extractor writes. Must be one of
                `REGISTERABLE_OUTPUT_FORMATS` — the backend cannot currently ingest the others, so
                registering an image with one would produce an extractor whose ingests always fail.
            parameters: Scalar parameters passed to the extractor.
            exit_code_mappings: Fallback canonical errors for failed container exit codes. A valid
                structured error in `/dev/termination-log` takes precedence over these mappings.
                Defaults to no mappings.
            resources: Compute resource overrides for this image's extractor container. Fields left
                as None use deployment-wide defaults. Defaults to no overrides.

        Returns:
            The newly registered image. Current backends push the image to the registry within this
            call and return it READY; if a backend processes asynchronously (a non-READY image),
            `set_active_image` polls it to readiness before activating (or use
            `ContainerImage.poll_until_ready` directly).

        Raises:
            ValueError: If `output_format` is not currently ingestible via containerized extraction.
            NominalAlreadyExistsError: If an image with this tag is already registered for this
                extractor.
            NominalInvalidArgumentError: If a `resources` field is outside its documented bounds.
                The server enforces these, so this surfaces only after the tarball is uploaded.
        """
        if output_format not in REGISTERABLE_OUTPUT_FORMATS:
            supported = ", ".join(sorted(fmt.name for fmt in REGISTERABLE_OUTPUT_FORMATS))
            raise ValueError(
                f"Output format {output_format.name} is not currently supported for containerized "
                f"extraction ingest; an image registered with it could never ingest data successfully. "
                f"Supported formats: {supported}."
            )
        if resources is None:
            resources = ContainerResources()
        timestamp_metadata = TimestampMetadata(
            series_name=default_timestamp_column, timestamp_type=default_timestamp_type
        )
        # Build the request before uploading so local conversion errors surface before a multi-GB upload.
        request = registry_pb2.CreateImageRequest(
            workspace_rid=self._workspace_rid,
            tag=tag,
            extractor_rid=self.rid,
            inputs=[i._to_proto() for i in inputs],
            parameters=[p._to_proto() for p in parameters],
            exit_code_mappings=[m._to_proto() for m in exit_code_mappings],
            file_output_format=output_format._to_proto(),
            default_timestamp_metadata=timestamp_metadata._to_proto(),
            resources=resources._to_proto(),
        )
        request.object_path = upload_multipart_file(
            self._workspace_rid,
            Path(tarball),
            self._clients.upload,
            header_provider=self._clients.header_provider,
            verify=self._clients.trust_store_path,
        )
        with translate_grpc_errors():
            response = self._clients.registry.CreateImage(request)
        return ContainerImage._from_proto(self._clients, self._workspace_rid, response.image)

    def search_container_images(
        self, *, tag: str | None = None, status: ContainerImageStatus | None = None
    ) -> Sequence[ContainerImage]:
        """Search for container images associated with this extractor

        Filters are ANDed together, e.g. `(image.tag == tag) and (image.status == status)`.

        Args:
            tag: If provided, only include images registered with this tag
            status: If provided, only include images with this status

        Returns:
            All container images matching all of the provided filters.
        """
        return _search_container_images(
            self._clients,
            tag=tag,
            status=status,
            extractor_rid=self.rid,
            workspace_rid=self._workspace_rid,
        )

    @classmethod
    def _from_proto(cls, clients: _Clients, msg: containerized_extractor_pb2.ContainerizedExtractor) -> Self:
        return cls(
            rid=msg.rid,
            name=msg.name,
            description=msg.description if msg.HasField("description") else None,
            is_archived=msg.is_archived,
            active_image=(
                ContainerImage._from_proto(clients, msg.workspace_rid, msg.active_container_image)
                if msg.HasField("active_container_image")
                else None
            ),
            created_at=msg.created_at.ToNanoseconds(),
            labels=list(msg.labels),
            properties=dict(msg.properties),
            _workspace_rid=msg.workspace_rid,
            _clients=clients,
        )


def _extractor_argument_string(name: str, value: ExtractorArgument) -> str:
    match value:
        case str():
            return value
        case bool():
            return "true" if value else "false"
        case float():
            if not math.isfinite(value):
                raise ValueError(f"Extractor argument {name!r} must be finite, got {value!r}")
            return float.__repr__(value)
        case _:
            return int.__repr__(value)


def _normalize_containerized_arguments(arguments: Mapping[str, ExtractorArgument] | None) -> dict[str, str]:
    if arguments is None:
        return {}
    return {name: _extractor_argument_string(name, value) for name, value in arguments.items()}


def _create_containerized_extractor(
    clients: ContainerizedExtractor._Clients,
    name: str,
    *,
    description: str | None,
    labels: Sequence[str] | None,
    properties: Mapping[str, str] | None,
) -> ContainerizedExtractor:
    request = containerized_extractor_pb2.CreateContainerizedExtractorRequest(
        workspace_rid=clients.resolve_default_workspace_rid(),
        name=name,
        description=description,
        labels=list(labels or []),
        properties=dict(properties or {}),
    )
    with translate_grpc_errors():
        response = clients.containerized_extractor.CreateContainerizedExtractor(request)
    return ContainerizedExtractor._from_proto(clients, response.extractor)


def _get_containerized_extractor(
    clients: ContainerizedExtractor._Clients, rid: str, *, workspace_rid: str | None = None
) -> ContainerizedExtractor:
    if workspace_rid is None:
        workspace_rid = clients.resolve_default_workspace_rid()
    proto = _get_containerized_extractor_proto(clients, rid, workspace_rid=workspace_rid)
    return ContainerizedExtractor._from_proto(clients, proto)


def _get_containerized_extractor_proto(
    clients: ContainerizedExtractor._Clients, rid: str, *, workspace_rid: str
) -> containerized_extractor_pb2.ContainerizedExtractor:
    """Fetch the extractor and its current image in the selected workspace."""
    request = containerized_extractor_pb2.GetContainerizedExtractorRequest(rid=rid, workspace_rid=workspace_rid)
    with translate_grpc_errors():
        return clients.containerized_extractor.GetContainerizedExtractor(request).extractor


def _iter_search_containerized_extractors(
    clients: ContainerizedExtractor._Clients,
    *,
    include_archived: bool,
    file_extension: str | None,
    labels: Sequence[str] | None,
    properties: Mapping[str, str] | None,
    workspace_rid: str | None,
) -> Iterable[ContainerizedExtractor]:
    ws = clients.resolve_workspace(workspace_rid).rid
    extractors = search_containerized_extractors_paginated(
        clients.containerized_extractor,
        ws,
        include_archived=include_archived,
        file_extension=file_extension,
        labels=labels,
        properties=properties,
    )
    for extractor in extractors:
        yield ContainerizedExtractor._from_proto(clients, extractor)


def _search_containerized_extractors(
    clients: ContainerizedExtractor._Clients,
    *,
    include_archived: bool,
    file_extension: str | None,
    labels: Sequence[str] | None,
    properties: Mapping[str, str] | None,
    workspace_rid: str | None,
) -> Sequence[ContainerizedExtractor]:
    return list(
        _iter_search_containerized_extractors(
            clients,
            include_archived=include_archived,
            file_extension=file_extension,
            labels=labels,
            properties=properties,
            workspace_rid=workspace_rid,
        )
    )
