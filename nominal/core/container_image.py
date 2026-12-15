"""Container images backing v2 (Nominal-hosted) containerized extractors (nominal.registry.v2).

A container image is a `docker save` tarball pushed into Nominal's registry and registered against a
containerized extractor. The image carries the extractor's execution contract — inputs, parameters,
output format, timestamp metadata; the extractor itself (see `nominal.core.containerized_extractor`)
carries identity and selects exactly one registered image as active.
"""

from __future__ import annotations

import logging
import math
import re
import time
from dataclasses import KW_ONLY, dataclass, field
from datetime import timedelta
from decimal import Decimal
from enum import Enum
from functools import partial
from typing import Iterable, Mapping, Protocol, Self, Sequence, assert_never, cast

from nominal import ts
from nominal.core._clientsbunch import HasScoutParams
from nominal.core._utils.api_tools import HasRid, RefreshableMixin
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.pagination_tools import search_container_images_paginated
from nominal.core._utils.query_tools import create_search_container_images_query
from nominal.exceptions import NominalContainerImageError
from nominal.protos.registry.v2 import registry_pb2, registry_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC

logger = logging.getLogger(__name__)


class FileOutputFormat(Enum):
    """File format a containerized extractor writes its output data in."""

    MANIFEST = "MANIFEST"
    PARQUET = "PARQUET"
    CSV = "CSV"
    AVRO_STREAM = "AVRO_STREAM"
    PARQUET_TAR = "PARQUET_TAR"
    """Not currently ingestible via containerized extraction; `register_image` rejects it."""
    JSON_L = "JSON_L"
    """Not currently ingestible via containerized extraction; `register_image` rejects it."""
    UNSPECIFIED = "UNSPECIFIED"
    """Unset, or a format a newer server sent that this SDK doesn't know. Not registerable."""

    def _to_proto(self) -> registry_pb2.FileOutputFormat.ValueType:
        match self:
            case FileOutputFormat.UNSPECIFIED:
                result = registry_pb2.FILE_OUTPUT_FORMAT_UNSPECIFIED
            case FileOutputFormat.PARQUET:
                result = registry_pb2.FILE_OUTPUT_FORMAT_PARQUET
            case FileOutputFormat.CSV:
                result = registry_pb2.FILE_OUTPUT_FORMAT_CSV
            case FileOutputFormat.PARQUET_TAR:
                result = registry_pb2.FILE_OUTPUT_FORMAT_PARQUET_TAR
            case FileOutputFormat.AVRO_STREAM:
                result = registry_pb2.FILE_OUTPUT_FORMAT_AVRO_STREAM
            case FileOutputFormat.JSON_L:
                result = registry_pb2.FILE_OUTPUT_FORMAT_JSON_L
            case FileOutputFormat.MANIFEST:
                result = registry_pb2.FILE_OUTPUT_FORMAT_MANIFEST
            case _:
                assert_never(self)
        return result

    @classmethod
    def _from_proto(cls, value: registry_pb2.FileOutputFormat.ValueType) -> FileOutputFormat:
        match value:
            case registry_pb2.FILE_OUTPUT_FORMAT_PARQUET:
                result = cls.PARQUET
            case registry_pb2.FILE_OUTPUT_FORMAT_CSV:
                result = cls.CSV
            case registry_pb2.FILE_OUTPUT_FORMAT_PARQUET_TAR:
                result = cls.PARQUET_TAR
            case registry_pb2.FILE_OUTPUT_FORMAT_AVRO_STREAM:
                result = cls.AVRO_STREAM
            case registry_pb2.FILE_OUTPUT_FORMAT_JSON_L:
                result = cls.JSON_L
            case registry_pb2.FILE_OUTPUT_FORMAT_MANIFEST:
                result = cls.MANIFEST
            case _:
                # Unset, or a value a newer server sent that this SDK doesn't know.
                result = cls.UNSPECIFIED
        return result


REGISTERABLE_OUTPUT_FORMATS = frozenset(
    {
        FileOutputFormat.PARQUET,
        FileOutputFormat.CSV,
        FileOutputFormat.AVRO_STREAM,
        FileOutputFormat.MANIFEST,
    }
)
"""Output formats the backend can currently ingest via containerized extraction.

Registration accepts other formats server-side, but their ingest jobs would always fail
(the containerized transform path has no reader for them), so `register_image` rejects them
up-front. Update when the backend gains readers for the remaining formats.
"""


class ContainerImageStatus(Enum):
    """Lifecycle status of a container image: PENDING while being processed, then READY or FAILED."""

    UNSPECIFIED = "UNSPECIFIED"
    PENDING = "PENDING"
    READY = "READY"
    FAILED = "FAILED"

    def _to_proto(self) -> registry_pb2.ContainerImageStatus.ValueType:
        match self:
            case ContainerImageStatus.UNSPECIFIED:
                result = registry_pb2.CONTAINER_IMAGE_STATUS_UNSPECIFIED
            case ContainerImageStatus.PENDING:
                result = registry_pb2.CONTAINER_IMAGE_STATUS_PENDING
            case ContainerImageStatus.READY:
                result = registry_pb2.CONTAINER_IMAGE_STATUS_READY
            case ContainerImageStatus.FAILED:
                result = registry_pb2.CONTAINER_IMAGE_STATUS_FAILED
            case _:
                assert_never(self)
        return result

    @classmethod
    def _from_proto(cls, value: registry_pb2.ContainerImageStatus.ValueType) -> ContainerImageStatus:
        match value:
            case registry_pb2.CONTAINER_IMAGE_STATUS_PENDING:
                result = cls.PENDING
            case registry_pb2.CONTAINER_IMAGE_STATUS_READY:
                result = cls.READY
            case registry_pb2.CONTAINER_IMAGE_STATUS_FAILED:
                result = cls.FAILED
            case _:
                # Unset, or a value a newer server sent that this SDK doesn't know.
                result = cls.UNSPECIFIED
        return result


@dataclass(frozen=True)
class FileExtractionInput:
    """An input file the extractor consumes, exposed to the container via an environment variable."""

    name: str
    """Human-readable name of the input."""
    environment_variable: str
    """Environment variable through which the container receives the input file's path."""
    description: str | None = None
    """Human-readable description of the input."""
    file_suffixes: Sequence[str] = ()
    """File suffixes this input accepts (e.g. "csv", "mcap"); empty accepts any file."""
    required: bool = False
    """Whether an ingest must provide this input to run the extractor."""

    def _to_proto(self) -> registry_pb2.FileExtractionInput:
        return registry_pb2.FileExtractionInput(
            name=self.name,
            description=self.description,
            environment_variable=self.environment_variable,
            required=self.required,
            file_filters=[
                registry_pb2.FileFilter(suffix=registry_pb2.FileSuffix(suffix=s)) for s in self.file_suffixes
            ],
        )

    @classmethod
    def _from_proto(cls, msg: registry_pb2.FileExtractionInput) -> Self:
        return cls(
            name=msg.name,
            environment_variable=msg.environment_variable,
            file_suffixes=tuple(ff.suffix.suffix for ff in msg.file_filters if ff.WhichOneof("filter") == "suffix"),
            description=msg.description if msg.HasField("description") else None,
            required=msg.required,
        )


class ExtractorParameterKind(Enum):
    """Scalar types supported by the container image registry."""

    STRING = "string"
    BOOLEAN = "boolean"
    INTEGER = "integer"
    DOUBLE = "double"
    ENUM = "enum"

    @classmethod
    def _validate_constraints(
        cls,
        kind: ExtractorParameterKind | None,
        *,
        minimum: int | float | None,
        maximum: int | float | None,
        values: Sequence[str],
    ) -> tuple[ExtractorParameterKind | None, tuple[str, ...]]:
        """Return the normalized kind and the exact choices checked for registration."""
        if not isinstance(values, Sequence) or isinstance(values, str):
            raise TypeError("Enum choices must be a sequence of strings")
        choices = tuple(values)
        if kind is not None:
            kind = cls(kind)
        if kind is cls.ENUM:
            _validate_parameter_choices(choices)
            if len(choices) > 64:
                raise _UnsupportedParameterConstraint("Enum parameters accept at most 64 choices")
            if any(len(choice) > 255 for choice in choices):
                raise _UnsupportedParameterConstraint("Enum choices must be at most 255 characters")
        elif choices:
            raise ValueError("Only enum extractor parameters accept values")

        for bound in (minimum, maximum):
            if bound is None:
                continue
            if kind is cls.INTEGER:
                _validate_integer_bound(bound)
            elif kind is cls.DOUBLE:
                _validate_double_bound(bound)
            else:
                raise ValueError("Only numeric extractor parameters accept bounds")
        if minimum is not None and maximum is not None and minimum > maximum:
            raise ValueError("Parameter minimum must not exceed maximum")
        return kind, choices


def _validate_parameter_choices(values: tuple[str, ...]) -> None:
    """Check the choice constraints shared by the extractor and registry."""
    if not values or any(not isinstance(value, str) for value in values):
        raise ValueError("choices must contain strings and must not be empty")
    if len(set(values)) != len(values):
        raise ValueError("choices must be unique")


class _UnsupportedParameterConstraint(ValueError):
    """A valid Python converter constraint that the registry cannot represent."""


def _validate_integer_bound(bound: int | float) -> None:
    """Check the registry safe-integer range."""
    if not isinstance(bound, int) or isinstance(bound, bool):
        raise ValueError("Integer parameter bounds must be integers")
    if abs(bound) > 2**53 - 1:
        raise _UnsupportedParameterConstraint("Registry integer bounds must be between -(2**53 - 1) and 2**53 - 1")


def _validate_double_bound(bound: int | float) -> None:
    """Reject a bound that would change when encoded as a double."""
    if not isinstance(bound, (int, float)) or isinstance(bound, bool):
        raise ValueError("Double parameter bounds must be numbers")
    try:
        value = float(bound)
    except OverflowError:
        value = math.inf
    if not math.isfinite(value) or value != bound:
        raise _UnsupportedParameterConstraint("Double parameter bounds must be exactly representable as finite doubles")


def _parse_boolean_argument(value: str) -> bool | None:
    value = value.lower()
    if value in ("true", "1", "yes", "on"):
        return True
    if value in ("false", "0", "no", "off"):
        return False
    return None


def _parse_numeric_argument(kind: ExtractorParameterKind, name: str, value: str) -> Decimal | float:
    # Python strips NEXT LINE and the three nonbreaking spaces that Java's String.strip() leaves intact.
    if re.search(r"[\u0085\u00a0\u2007\u202f]", value):
        raise ValueError(f"Extractor argument {name!r} contains unsupported numeric whitespace")
    if kind is ExtractorParameterKind.INTEGER:
        # The registry accepts arbitrary-precision decimal integers. int(text) has a digit limit.
        text = value.strip()
        if re.fullmatch(r"[+-]?\d+(?:_\d+)*", text) is None:
            raise ValueError(f"Extractor argument {name!r} must be an integer")
        return Decimal(text)
    try:
        number = float(value)
        if math.isfinite(number):
            return number
    except ValueError:
        pass
    raise ValueError(f"Extractor argument {name!r} must be a finite double")


@dataclass(frozen=True)
class FileExtractionParameter:
    """A scalar parameter passed to the extractor via an environment variable.

    Integer bounds range from ``-(2**53 - 1)`` to ``2**53 - 1``. Double bounds must be
    exactly representable as finite doubles. Enum parameters accept 1 to 64 distinct
    strings of up to 255 Unicode code points each.

    Use `FileExtractionParameter.create` to check constraints immediately. Image registration
    also checks parameters constructed directly before uploading the image.
    """

    name: str
    """Human-readable name of the parameter."""
    environment_variable: str
    """Environment variable through which the container receives the parameter's value."""
    description: str | None = None
    """Human-readable description of the parameter."""
    required: bool = False
    """Whether an ingest must provide this parameter to run the extractor."""

    _: KW_ONLY
    type: ExtractorParameterKind | None = None
    """Registered wire type. An absent type accepts arbitrary text."""
    minimum: int | float | None = None
    """Inclusive lower bound for a numeric parameter."""
    maximum: int | float | None = None
    """Inclusive upper bound for a numeric parameter."""
    values: Sequence[str] = ()
    """Allowed case-sensitive strings for an enum parameter."""

    @classmethod
    def create(
        cls,
        name: str,
        environment_variable: str,
        *,
        description: str | None = None,
        required: bool = False,
        type: ExtractorParameterKind | None = None,
        minimum: int | float | None = None,
        maximum: int | float | None = None,
        values: Sequence[str] = (),
    ) -> Self:
        """Validate a parameter for registration and snapshot its enum choices.

        Args:
            name: Display name of the parameter.
            environment_variable: Environment variable the container reads.
            description: Description shown to users.
            required: Whether an ingest must supply the parameter.
            type: Registered type. Omit it to accept arbitrary text.
            minimum: Inclusive lower bound for an integer or double.
            maximum: Inclusive upper bound for an integer or double.
            values: Allowed case-sensitive strings for an enum.

        Returns:
            The parameter to pass to `ContainerizedExtractor.register_image`.

        Raises:
            ValueError: Constraints conflict with the type or exceed registry limits.
            TypeError: Enum choices are not a sequence of strings.
        """
        kind, choices = ExtractorParameterKind._validate_constraints(
            type, minimum=minimum, maximum=maximum, values=values
        )
        return cls(
            name,
            environment_variable,
            description,
            required,
            type=kind,
            minimum=minimum,
            maximum=maximum,
            values=choices,
        )

    def _type_proto(self) -> registry_pb2.ParameterType | None:
        kind, choices = ExtractorParameterKind._validate_constraints(
            self.type, minimum=self.minimum, maximum=self.maximum, values=self.values
        )
        match kind:
            case None:
                return None
            case ExtractorParameterKind.STRING:
                return registry_pb2.ParameterType(string=registry_pb2.StringParameterType())
            case ExtractorParameterKind.BOOLEAN:
                return registry_pb2.ParameterType(boolean=registry_pb2.BooleanParameterType())
            case ExtractorParameterKind.INTEGER:
                # Integer bounds are checked before serialization.
                return registry_pb2.ParameterType(
                    integer=registry_pb2.IntegerParameterType(
                        minimum=cast(int | None, self.minimum), maximum=cast(int | None, self.maximum)
                    )
                )
            case ExtractorParameterKind.DOUBLE:
                return registry_pb2.ParameterType(
                    double=registry_pb2.DoubleParameterType(minimum=self.minimum, maximum=self.maximum)
                )
            case ExtractorParameterKind.ENUM:
                return registry_pb2.ParameterType(enum=registry_pb2.EnumParameterType(values=choices))
            case _:
                assert_never(kind)

    def _to_proto(self) -> registry_pb2.FileExtractionParameter:
        return registry_pb2.FileExtractionParameter(
            name=self.name,
            description=self.description,
            environment_variable=self.environment_variable,
            required=self.required,
            type=self._type_proto(),
        )

    @classmethod
    def _from_proto(cls, msg: registry_pb2.FileExtractionParameter) -> Self:
        variant = msg.type.WhichOneof("kind")
        kind = ExtractorParameterKind(variant) if variant is not None else None
        parameter = partial(
            cls,
            name=msg.name,
            environment_variable=msg.environment_variable,
            description=msg.description if msg.HasField("description") else None,
            required=msg.required,
            type=kind,
        )
        match kind:
            case ExtractorParameterKind.INTEGER | ExtractorParameterKind.DOUBLE:
                bounds = msg.type.integer if kind is ExtractorParameterKind.INTEGER else msg.type.double
                return parameter(
                    minimum=bounds.minimum if bounds.HasField("minimum") else None,
                    maximum=bounds.maximum if bounds.HasField("maximum") else None,
                )
            case ExtractorParameterKind.ENUM:
                return parameter(values=tuple(msg.type.enum.values))
            case None | ExtractorParameterKind.STRING | ExtractorParameterKind.BOOLEAN:
                return parameter()
            case _:
                assert_never(kind)

    def _validate_argument(self, value: str) -> None:
        name = self.environment_variable
        if not value and not self.required:
            logger.debug("passing through empty optional argument %s", name)
            return
        match self.type:
            case None:
                logger.debug("passing through untyped argument %s", name)
                return
            case ExtractorParameterKind.STRING:
                pass
            case ExtractorParameterKind.INTEGER | ExtractorParameterKind.DOUBLE:
                number = _parse_numeric_argument(self.type, name, value)
                if self.minimum is not None and number < self.minimum:
                    raise ValueError(f"Extractor argument {name!r} must be at least {self.minimum}")
                if self.maximum is not None and number > self.maximum:
                    raise ValueError(f"Extractor argument {name!r} must be at most {self.maximum}")
            case ExtractorParameterKind.BOOLEAN:
                if _parse_boolean_argument(value) is None:
                    raise ValueError(f"Extractor argument {name!r} must be a boolean")
            case ExtractorParameterKind.ENUM:
                if value not in self.values:
                    raise ValueError(f"Extractor argument {name!r} must be one of the registered choices")
            case _:
                assert_never(self.type)
        logger.debug("validated %s as %s", name, self.type.value)


RESERVED_EXTRACTOR_ERROR_CODES = frozenset(
    {
        "IMAGE_PULL_FAILED",
        "EXTRACTOR_TIMEOUT",
        "EXTRACTOR_UNSCHEDULABLE",
        "EXTRACTOR_OOM_KILLED",
        "OUTPUT_UPLOAD_FAILED",
        "INVALID_OUTPUT",
        "UNKNOWN",
    }
)
"""Platform-owned error codes that extractor declarations must not redefine."""


@dataclass(frozen=True)
class ExitCodeMapping:
    """Map a failed container's exit code to a canonical extractor error.

    Registered on a container image and used when the extractor does not emit a valid structured
    error in `/dev/termination-log`. A valid structured termination error takes precedence.
    """

    exit_code: int
    """Container process exit code this mapping applies to."""
    code: str
    """Machine-readable error code chosen by the extractor author.

    Do not use platform-owned codes listed in :data:`RESERVED_EXTRACTOR_ERROR_CODES`.
    """
    message: str
    """Human-readable fallback message for this error."""
    retryable: bool = False
    """Whether the platform may retry the ingest for this failure."""

    def _to_proto(self) -> registry_pb2.ExitCodeMapping:
        return registry_pb2.ExitCodeMapping(
            exit_code=self.exit_code,
            code=self.code,
            message=self.message,
            retryable=self.retryable,
        )

    @classmethod
    def _from_proto(cls, msg: registry_pb2.ExitCodeMapping) -> Self:
        return cls(exit_code=msg.exit_code, code=msg.code, message=msg.message, retryable=msg.retryable)


@dataclass(frozen=True)
class ContainerResources:
    """Compute resources for an extractor container.

    Each unset field uses the deployment-wide default. Bounds are enforced by the server;
    a valid request may still exceed the resources available in the cluster.
    """

    cpu_cores: int | None = None
    """CPU cores requested for the container (1–32)."""
    memory_gib: int | None = None
    """Memory in GiB, used as both the request and the limit (1–128)."""
    disk_gib: int | None = None
    """Size in GiB of each ephemeral input and output volume (1–512)."""

    def _to_proto(self) -> registry_pb2.ContainerResources:
        return registry_pb2.ContainerResources(
            cpu_cores=self.cpu_cores,
            memory_gib=self.memory_gib,
            disk_gib=self.disk_gib,
        )

    @classmethod
    def _from_proto(cls, msg: registry_pb2.ContainerResources) -> Self:
        return cls(
            cpu_cores=msg.cpu_cores if msg.HasField("cpu_cores") else None,
            memory_gib=msg.memory_gib if msg.HasField("memory_gib") else None,
            disk_gib=msg.disk_gib if msg.HasField("disk_gib") else None,
        )


@dataclass(frozen=True)
class TimestampMetadata:
    """How timestamps in the extractor's output data are encoded (the timestamp column + its type)."""

    series_name: str
    """Name of the column containing timestamp data in the extractor's output files."""
    timestamp_type: ts._AnyTimestampType
    """How timestamps in that column are interpreted."""

    def _to_proto(self) -> registry_pb2.TimestampMetadata:
        return registry_pb2.TimestampMetadata(
            series_name=self.series_name,
            timestamp_type=ts._to_typed_timestamp_type(self.timestamp_type)._to_proto(),
        )

    @classmethod
    def _from_proto(cls, msg: registry_pb2.TimestampMetadata) -> Self:
        return cls(
            series_name=msg.series_name,
            timestamp_type=ts._proto_timestamp_type_to_typed_timestamp_type(msg.timestamp_type),
        )


# The registry's requests are workspace-scoped but its ContainerImage message does not echo the
# workspace, so instances store the workspace_rid they were fetched with and subclass the base
# RefreshableMixin directly, re-supplying it in _refresh_to_self. This shape is unique to
# nominal.registry.v2 in the current proto surface (newer v2 resources echo their workspace), so
# it stays a documented one-off rather than a mixin variant.
@dataclass(frozen=True)
class ContainerImage(HasRid, RefreshableMixin[registry_pb2.ContainerImage]):
    """A container image registered against a containerized extractor (nominal.registry.v2)."""

    rid: str
    tag: str
    status: ContainerImageStatus
    size_bytes: int
    created_at: IntegralNanosecondsUTC
    extractor_rid: str
    inputs: Sequence[FileExtractionInput]
    parameters: Sequence[FileExtractionParameter]
    exit_code_mappings: Sequence[ExitCodeMapping]
    """Fallback errors for failed container exit codes; empty when no mappings are registered."""
    file_output_format: FileOutputFormat
    default_timestamp_metadata: TimestampMetadata | None
    """How timestamps in the extractor's output are encoded, when nothing more specific applies.

    Per output file, the backend resolves timestamp metadata in this order:

    1. For MANIFEST-format extractors, the metadata a manifest output declares for itself;
    2. the ingest request's override (`Dataset.add_containerized`'s `timestamp_column`/`timestamp_type`);
    3. this default.

    The request-override-or-default portion is resolved before the container runs, and ingestion fails
    if both are absent — a fully-descriptive manifest alone is not sufficient. Always set on images
    registered through this SDK (registration requires it); may be None on images from older
    registration paths, in which case every ingest must supply an override.
    """
    resources: ContainerResources
    """Resource overrides for the extractor container; fields left as None use deployment-wide defaults."""
    _workspace_rid: str = field(repr=False)
    _clients: _Clients = field(repr=False)

    class _Clients(HasScoutParams, Protocol):
        @property
        def registry(self) -> registry_pb2_grpc.RegistryServiceStub: ...

    def _get_latest_api(self) -> registry_pb2.ContainerImage:
        with translate_grpc_errors():
            return self._clients.registry.GetImage(
                registry_pb2.GetImageRequest(rid=self.rid, workspace_rid=self._workspace_rid)
            ).image

    def _refresh_to_self(self, msg: registry_pb2.ContainerImage) -> Self:
        return type(self)._from_proto(self._clients, self._workspace_rid, msg)

    def delete(self) -> None:
        """Delete this image.

        Fails server-side if an extractor still references it as its active image.
        """
        with translate_grpc_errors():
            self._clients.registry.DeleteImage(
                registry_pb2.DeleteImageRequest(rid=self.rid, workspace_rid=self._workspace_rid)
            )

    def _validate_arguments(self, arguments: Mapping[str, str]) -> None:
        if not arguments:
            return
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "checking arguments for extractor %s against image %s before upload", self.extractor_rid, self.rid
            )
            unknown = arguments.keys() - {p.environment_variable for p in self.parameters}
            if unknown:
                logger.debug("passing through %d unregistered argument(s)", len(unknown))
        for parameter in self.parameters:
            name = parameter.environment_variable
            if name not in arguments:
                continue
            try:
                parameter._validate_argument(arguments[name])
            except ValueError:
                logger.debug("rejected %s before upload (registered type %s)", name, parameter.type)
                raise

    def poll_until_ready(self, interval: timedelta = timedelta(seconds=1)) -> Self:
        """Block until this image has finished processing server-side, refreshing in place.

        This method polls Nominal for the image's status on an interval.

        Args:
            interval: How often to poll for the image's status.

        Returns:
            This instance, once its status is `ContainerImageStatus.READY`.

        Raises:
            NominalContainerImageError: If the image reaches a state from which it cannot become
                READY (FAILED, or a status this SDK doesn't recognize).
        """
        while True:
            self.refresh()
            match self.status:
                case ContainerImageStatus.READY:
                    return self
                case ContainerImageStatus.PENDING:
                    pass
                case ContainerImageStatus.FAILED | ContainerImageStatus.UNSPECIFIED:
                    raise NominalContainerImageError(
                        f"Container image {self.rid!r} (tag {self.tag!r}) cannot become READY: "
                        f"status is {self.status.name}."
                    )
                case _:
                    assert_never(self.status)
            time.sleep(interval.total_seconds())

    @classmethod
    def _from_proto(cls, clients: _Clients, workspace_rid: str, msg: registry_pb2.ContainerImage) -> Self:
        return cls(
            rid=msg.rid,
            tag=msg.tag,
            status=ContainerImageStatus._from_proto(msg.status),
            size_bytes=msg.size_bytes,
            created_at=msg.created_at.ToNanoseconds(),
            extractor_rid=msg.extractor_rid,
            inputs=tuple(FileExtractionInput._from_proto(i) for i in msg.inputs),
            parameters=tuple(FileExtractionParameter._from_proto(p) for p in msg.parameters),
            exit_code_mappings=tuple(ExitCodeMapping._from_proto(m) for m in msg.exit_code_mappings),
            file_output_format=FileOutputFormat._from_proto(msg.file_output_format),
            default_timestamp_metadata=(
                TimestampMetadata._from_proto(msg.default_timestamp_metadata)
                if msg.HasField("default_timestamp_metadata")
                else None
            ),
            resources=ContainerResources._from_proto(msg.resources),
            _workspace_rid=workspace_rid,
            _clients=clients,
        )


def _get_container_image(clients: ContainerImage._Clients, rid: str) -> ContainerImage:
    ws = clients.resolve_default_workspace_rid()
    with translate_grpc_errors():
        response = clients.registry.GetImage(registry_pb2.GetImageRequest(rid=rid, workspace_rid=ws))
    return ContainerImage._from_proto(clients, ws, response.image)


def _iter_search_container_images(
    clients: ContainerImage._Clients,
    *,
    tag: str | None = None,
    status: ContainerImageStatus | None = None,
    extractor_rid: str | None = None,
    workspace_rid: str | None = None,
) -> Iterable[ContainerImage]:
    ws = clients.resolve_workspace(workspace_rid).rid
    search_filter = create_search_container_images_query(
        tag=tag,
        status=status,
        extractor_rid=extractor_rid,
    )
    for img in search_container_images_paginated(clients.registry, ws, search_filter):
        yield ContainerImage._from_proto(clients, ws, img)


def _search_container_images(
    clients: ContainerImage._Clients,
    *,
    tag: str | None = None,
    status: ContainerImageStatus | None = None,
    extractor_rid: str | None = None,
    workspace_rid: str | None = None,
) -> Sequence[ContainerImage]:
    return list(
        _iter_search_container_images(
            clients=clients,
            tag=tag,
            status=status,
            extractor_rid=extractor_rid,
            workspace_rid=workspace_rid,
        )
    )
