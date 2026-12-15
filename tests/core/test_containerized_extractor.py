from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from nominal import core
from nominal.core import containerized_extractor
from nominal.core.container_image import FileOutputFormat
from nominal.core.containerized_extractor import (
    ContainerizedExtractor,
    _create_containerized_extractor,
    _search_containerized_extractors,
)
from nominal.exceptions import NominalContainerImageError
from nominal.protos.ingest.v2 import containerized_extractor_pb2
from nominal.protos.registry.v2 import registry_pb2


def _clients() -> MagicMock:
    clients = MagicMock()
    clients.auth_header = "Bearer test-token"
    clients.resolve_default_workspace_rid.return_value = "ri.workspace.default"
    clients.resolve_workspace.return_value.rid = "ri.workspace.default"
    return clients


def _ext(rid: str) -> containerized_extractor_pb2.ContainerizedExtractor:
    return containerized_extractor_pb2.ContainerizedExtractor(
        rid=rid, workspace_rid="ri.workspace.default", name=rid, is_archived=False
    )


def _img(rid: str, status: registry_pb2.ContainerImageStatus.ValueType) -> registry_pb2.ContainerImage:
    return registry_pb2.ContainerImage(rid=rid, tag="v1", extractor_rid="ri.ext", status=status)


def _registrable_extractor(clients: MagicMock, tmp_path: Path) -> tuple[ContainerizedExtractor, Path]:
    tarball = tmp_path / "extractor.tar"
    tarball.touch()
    return ContainerizedExtractor._from_proto(clients, _ext("ri.ext")), tarball


def _pages() -> list[containerized_extractor_pb2.SearchContainerizedExtractorsResponse]:
    return [
        containerized_extractor_pb2.SearchContainerizedExtractorsResponse(
            extractors=[_ext("a")], next_page_token="tok"
        ),
        containerized_extractor_pb2.SearchContainerizedExtractorsResponse(extractors=[_ext("b")], next_page_token=""),
    ]


def test_search_extractors_follows_pagination_cursors() -> None:
    """Search accumulates results across pages until the server returns an empty next_page_token."""
    clients = _clients()
    clients.containerized_extractor.SearchContainerizedExtractors.side_effect = _pages()

    results = _search_containerized_extractors(
        clients, include_archived=False, file_extension=None, labels=None, properties=None, workspace_rid=None
    )

    assert [e.rid for e in results] == ["a", "b"]
    assert clients.containerized_extractor.SearchContainerizedExtractors.call_count == 2
    second_call_request = clients.containerized_extractor.SearchContainerizedExtractors.call_args_list[1].args[0]
    assert second_call_request.next_page_token == "tok"


def test_search_repeats_metadata_filters_on_every_page() -> None:
    """Metadata filters are materialized once, so a single-pass labels iterator still filters page two."""
    clients = _clients()
    clients.containerized_extractor.SearchContainerizedExtractors.side_effect = _pages()

    _search_containerized_extractors(
        clients,
        include_archived=False,
        file_extension=None,
        labels=iter(["owned", "production"]),
        properties={"team": "example-team"},
        workspace_rid=None,
    )

    requests = [call.args[0] for call in clients.containerized_extractor.SearchContainerizedExtractors.call_args_list]
    assert [(list(r.labels), dict(r.properties)) for r in requests] == [
        (["owned", "production"], {"team": "example-team"}),
        (["owned", "production"], {"team": "example-team"}),
    ]


def test_create_defaults_workspace_to_client_default() -> None:
    """When workspace_rid is omitted, the request uses the client's resolved default workspace."""
    clients = _clients()
    clients.containerized_extractor.CreateContainerizedExtractor.return_value = (
        containerized_extractor_pb2.CreateContainerizedExtractorResponse(extractor=_ext("a"))
    )

    _create_containerized_extractor(clients, "a", description=None, labels=None, properties=None)

    request = clients.containerized_extractor.CreateContainerizedExtractor.call_args.args[0]
    assert request.workspace_rid == "ri.workspace.default"


@pytest.mark.parametrize(
    ("labels", "properties", "expected"),
    [
        pytest.param(None, None, None, id="omitted"),
        pytest.param([], {}, ([], {}), id="cleared"),
        pytest.param(["owned"], {"team": "example-team"}, (["owned"], {"team": "example-team"}), id="replaced"),
    ],
)
def test_update_distinguishes_omitted_metadata_from_explicit_values(
    labels: list[str] | None,
    properties: dict[str, str] | None,
    expected: tuple[list[str], dict[str, str]] | None,
) -> None:
    """None omits metadata from the request; any collection sends wrappers that replace it."""
    clients = _clients()
    extractor = ContainerizedExtractor._from_proto(clients, _ext("ri.ext"))
    clients.containerized_extractor.UpdateContainerizedExtractor.return_value = (
        containerized_extractor_pb2.UpdateContainerizedExtractorResponse(extractor=_ext("ri.ext"))
    )

    extractor.update(labels=labels, properties=properties)

    request = clients.containerized_extractor.UpdateContainerizedExtractor.call_args.args[0]
    assert request.HasField("labels") is (expected is not None)
    assert request.HasField("properties") is (expected is not None)
    if expected is not None:
        assert (list(request.labels.labels), dict(request.properties.properties)) == expected


def test_extractor_lookup_preserves_constraints_that_cannot_be_registered() -> None:
    """Stored image metadata stays readable even when a new write would violate registry limits."""
    clients = _clients()
    response = containerized_extractor_pb2.GetContainerizedExtractorResponse(extractor=_ext("ri.ext"))
    parameters = response.extractor.active_container_image.parameters
    bounds = parameters.add(environment_variable="STRIDE").type.integer
    bounds.minimum, bounds.maximum = 5, 1
    parameters.add(environment_variable="LIMIT").type.integer.maximum = 2**53
    parameters.add(environment_variable="MODE").type.enum.values.extend(["fast", "fast"])
    clients.containerized_extractor.GetContainerizedExtractor.return_value = response

    extractor = core.NominalClient(_clients=clients).get_containerized_extractor("ri.ext")

    assert extractor.active_image is not None
    stride, limit, mode = extractor.active_image.parameters
    assert (stride.minimum, stride.maximum) == (5, 1)
    assert limit.maximum == 2**53
    assert mode.values == ("fast", "fast")
    with pytest.raises(ValueError, match="minimum"):
        stride._to_proto()
    with pytest.raises(ValueError, match="integer bounds"):
        limit._to_proto()
    with pytest.raises(ValueError, match="unique"):
        mode._to_proto()


def test_extractor_refresh_updates_fields_in_place() -> None:
    """Refresh uses the extractor’s own workspace and updates the same instance."""
    clients = _clients()
    original = _ext("ri.ext")
    original.workspace_rid = "ri.workspace.other"
    extractor = ContainerizedExtractor._from_proto(clients, original)
    refreshed = containerized_extractor_pb2.ContainerizedExtractor(
        rid="ri.ext", workspace_rid=original.workspace_rid, name="renamed", is_archived=True
    )
    clients.containerized_extractor.GetContainerizedExtractor.return_value = (
        containerized_extractor_pb2.GetContainerizedExtractorResponse(extractor=refreshed)
    )

    returned = extractor.refresh()

    assert returned is extractor
    assert extractor.name == "renamed"
    assert extractor.is_archived is True
    clients.containerized_extractor.GetContainerizedExtractor.assert_called_once_with(
        containerized_extractor_pb2.GetContainerizedExtractorRequest(
            rid=original.rid, workspace_rid=original.workspace_rid
        )
    )


def test_set_active_image_raises_when_image_not_ready() -> None:
    """With polling disabled, activating a non-READY image raises up-front without sending an update."""
    clients = _clients()
    extractor = ContainerizedExtractor._from_proto(clients, _ext("ri.ext"))
    clients.registry.GetImage.return_value = registry_pb2.GetImageResponse(
        image=_img("ri.img.1", registry_pb2.CONTAINER_IMAGE_STATUS_PENDING)
    )

    with pytest.raises(NominalContainerImageError, match="PENDING"):
        extractor.set_active_image("ri.img.1", poll_until_ready=False)

    clients.containerized_extractor.UpdateContainerizedExtractor.assert_not_called()


@pytest.mark.parametrize("output_format", [FileOutputFormat.JSON_L, FileOutputFormat.PARQUET_TAR])
def test_register_image_rejects_non_ingestible_output_formats_before_uploading(
    output_format: FileOutputFormat,
) -> None:
    """Formats the backend can't ingest fail up-front, before the tarball upload starts."""
    clients = _clients()
    extractor = ContainerizedExtractor._from_proto(clients, _ext("ri.ext"))

    with pytest.raises(ValueError, match=output_format.name):
        extractor.register_image(
            "extractor.tar",
            tag="v1",
            inputs=[],
            default_timestamp_column="ts",
            default_timestamp_type="iso_8601",
            output_format=output_format,
        )

    clients.upload.CreateMultipartUpload.assert_not_called()
    clients.registry.CreateImage.assert_not_called()


def test_register_image_checks_direct_parameter_before_upload() -> None:
    """The plain dataclass constructor cannot bypass validation at registration."""
    clients = _clients()
    extractor = ContainerizedExtractor._from_proto(clients, _ext("ri.ext"))
    parameter = core.FileExtractionParameter("Stride", "STRIDE", type=core.ExtractorParameterKind.INTEGER, minimum=1.5)

    with patch.object(containerized_extractor, "upload_multipart_file") as upload:
        with pytest.raises(ValueError, match="integer"):
            extractor.register_image(
                "extractor.tar",
                tag="v1",
                inputs=[],
                parameters=[parameter],
                default_timestamp_column="ts",
                default_timestamp_type="iso_8601",
            )
    upload.assert_not_called()
    clients.registry.CreateImage.assert_not_called()


@pytest.fixture
def uploaded_image() -> Iterator[None]:
    """Give registration a completed tarball upload at the storage boundary."""
    with patch.object(containerized_extractor, "upload_multipart_file", return_value="s3://image"):
        yield


@pytest.mark.usefixtures("uploaded_image")
def test_register_image_sends_exit_code_mappings_and_returns_registered_errors(tmp_path: Path) -> None:
    """Registration sends each error mapping and retains the mappings returned by the registry."""
    clients = _clients()
    extractor, tarball = _registrable_extractor(clients, tmp_path)
    mappings = [
        core.ExitCodeMapping(exit_code=2, code="INVALID_INPUT", message="Input is invalid"),
        core.ExitCodeMapping(exit_code=75, code="SOURCE_UNAVAILABLE", message="Try again", retryable=True),
    ]
    expected = [
        registry_pb2.ExitCodeMapping(exit_code=2, code="INVALID_INPUT", message="Input is invalid"),
        registry_pb2.ExitCodeMapping(exit_code=75, code="SOURCE_UNAVAILABLE", message="Try again", retryable=True),
    ]
    response_image = _img("ri.img", registry_pb2.CONTAINER_IMAGE_STATUS_READY)
    response_image.exit_code_mappings.extend(expected)
    clients.registry.CreateImage.return_value = registry_pb2.CreateImageResponse(image=response_image)

    image = extractor.register_image(
        tarball,
        tag="v1",
        inputs=[],
        default_timestamp_column="ts",
        default_timestamp_type="iso_8601",
        exit_code_mappings=mappings,
    )

    request = clients.registry.CreateImage.call_args.args[0]
    assert request.object_path == "s3://image"
    assert list(request.exit_code_mappings) == expected
    assert tuple(image.exit_code_mappings) == tuple(mappings)


@pytest.mark.usefixtures("uploaded_image")
def test_register_image_sends_only_the_resource_fields_it_was_given(tmp_path: Path) -> None:
    """Registration sends each set resource field, omits unset ones rather than zeroing them, and adopts the echo."""
    clients = _clients()
    extractor, tarball = _registrable_extractor(clients, tmp_path)
    response_image = _img("ri.img", registry_pb2.CONTAINER_IMAGE_STATUS_READY)
    response_image.resources.memory_gib = 16
    clients.registry.CreateImage.return_value = registry_pb2.CreateImageResponse(image=response_image)

    image = extractor.register_image(
        tarball,
        tag="v1",
        inputs=[],
        default_timestamp_column="ts",
        default_timestamp_type="iso_8601",
        resources=core.ContainerResources(cpu_cores=4, disk_gib=64),
    )

    request = clients.registry.CreateImage.call_args.args[0]
    assert request.resources == registry_pb2.ContainerResources(cpu_cores=4, disk_gib=64)
    assert image.resources == core.ContainerResources(memory_gib=16)


@pytest.mark.usefixtures("uploaded_image")
def test_register_image_without_resources_sends_no_overrides(tmp_path: Path) -> None:
    """Omitting resources sends no override fields, so every resource uses the deployment-wide default."""
    clients = _clients()
    extractor, tarball = _registrable_extractor(clients, tmp_path)
    clients.registry.CreateImage.return_value = registry_pb2.CreateImageResponse(
        image=_img("ri.img", registry_pb2.CONTAINER_IMAGE_STATUS_READY)
    )

    image = extractor.register_image(
        tarball,
        tag="v1",
        inputs=[],
        default_timestamp_column="ts",
        default_timestamp_type="iso_8601",
    )

    request = clients.registry.CreateImage.call_args.args[0]
    assert request.resources == registry_pb2.ContainerResources()
    assert image.resources == core.ContainerResources()


def test_register_image_rejects_unserializable_resources_before_uploading(tmp_path: Path) -> None:
    """A resource value protobuf cannot encode fails registration before any tarball bytes are uploaded."""
    clients = _clients()
    extractor, tarball = _registrable_extractor(clients, tmp_path)

    with pytest.raises(ValueError, match="out of range"):
        extractor.register_image(
            tarball,
            tag="v1",
            inputs=[],
            default_timestamp_column="ts",
            default_timestamp_type="iso_8601",
            resources=core.ContainerResources(cpu_cores=-1),
        )

    clients.upload.CreateMultipartUpload.assert_not_called()


def test_set_active_image_polls_then_activates() -> None:
    """By default, a rid is fetched in the extractor's workspace, awaited until READY, then activated."""
    clients = _clients()
    extractor = ContainerizedExtractor._from_proto(clients, _ext("ri.ext"))
    clients.registry.GetImage.side_effect = [
        registry_pb2.GetImageResponse(image=_img("ri.img.1", registry_pb2.CONTAINER_IMAGE_STATUS_PENDING)),
        registry_pb2.GetImageResponse(image=_img("ri.img.1", registry_pb2.CONTAINER_IMAGE_STATUS_READY)),
    ]
    clients.containerized_extractor.UpdateContainerizedExtractor.return_value = (
        containerized_extractor_pb2.UpdateContainerizedExtractorResponse(extractor=_ext("ri.ext"))
    )

    extractor.set_active_image("ri.img.1")

    assert clients.registry.GetImage.call_args_list[0].args[0].workspace_rid == "ri.workspace.default"
    update_request = clients.containerized_extractor.UpdateContainerizedExtractor.call_args.args[0]
    assert update_request.active_container_image_rid == "ri.img.1"
