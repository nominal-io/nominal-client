"""Registration metadata comes only from static declarations."""

from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest

from nominal.core import ExtractorParameterKind
from nominal.core.container_image import FileExtractionInput, FileExtractionParameter, FileOutputFormat
from nominal.experimental import extractor as ex
from nominal.protos.registry.v2 import registry_pb2


def test_registration_is_pure_and_ordered():
    """Registration preserves declaration order without invoking converters or reading the environment."""

    def converter(raw):
        raise AssertionError("must not convert")

    @ex.manifest_extractor(default_timestamp_column="time", default_timestamp_type="epoch_microseconds")
    @ex.input("recording", name="Flight recording", description="Data", file_suffixes=["mcap"])
    @ex.input("calibration", default=None)
    @ex.parameter("parts", envvar="PART_COUNT", type=converter, default=2, description="Partitions")
    def extract(ctx, recording: Path, calibration: Path | None, parts: int):
        raise AssertionError("must not run")

    with patch("os.environ") as environ:
        environ.get.side_effect = AssertionError("must not read environment")
        actual = extract.registration_kwargs()
    assert actual == {
        "inputs": [
            FileExtractionInput("Flight recording", "RECORDING", "Data", ("mcap",), True),
            FileExtractionInput("calibration", "CALIBRATION", required=False),
        ],
        "exit_code_mappings": [],
        "parameters": [FileExtractionParameter("parts", "PART_COUNT", "Partitions", False)],
        "output_format": FileOutputFormat.MANIFEST,
        "default_timestamp_column": "time",
        "default_timestamp_type": "epoch_microseconds",
    }
    actual["inputs"].clear()
    assert len(extract.registration_kwargs()["inputs"]) == 2


def test_error_registration_derives_fallback_message_when_omitted() -> None:
    """Registration derives readable fallback text when a declaration omits its message."""

    @ex.manifest_extractor(default_timestamp_column="time", default_timestamp_type="epoch_seconds")
    @ex.error(ValueError, code="MALFORMED_INPUT", exit_code=65)
    def extract(ctx):
        pass

    [mapping] = extract.registration_kwargs()["exit_code_mappings"]
    assert mapping.code == "MALFORMED_INPUT"
    assert mapping.message == "Malformed input"


@pytest.mark.parametrize("declared", [False, True])
def test_legacy_lookups_never_appear_in_registration(declared):
    """Only decorators contribute metadata, including on partially migrated callbacks."""

    def extract(ctx, **kwargs):
        ctx.input("HIDDEN")
        ctx.param("SECRET")

    # Explicit callback argument needed only when using a declaration.
    if declared:

        def extract(ctx, value):
            ctx.param("SECRET")

        extract = ex.parameter("value")(extract)
    entrypoint = ex.manifest_extractor(extract, default_timestamp_column="time", default_timestamp_type="epoch_seconds")
    metadata = entrypoint.registration_kwargs()
    assert metadata["inputs"] == []
    assert [p.environment_variable for p in metadata["parameters"]] == (["VALUE"] if declared else [])


@pytest.mark.parametrize("outer", [ex.manifest_extractor, ex.single_file_extractor])
def test_registration_requires_explicit_timestamp_pair(outer):
    """Registration requires both timestamp settings for either output contract."""
    with pytest.raises(ValueError, match="timestamp"):
        outer(lambda ctx: None, default_timestamp_column="time")
    with pytest.raises(ValueError, match="timestamp"):
        outer(lambda ctx: None).registration_kwargs()


def test_single_file_requires_format_only_for_registration():
    """A single-file extractor can run without a format but cannot export registration without one."""
    extract = ex.single_file_extractor(
        lambda ctx: None, default_timestamp_column="time", default_timestamp_type="epoch_seconds"
    )
    with pytest.raises(ValueError, match="output_format"):
        extract.registration_kwargs()


@pytest.mark.parametrize(
    "format", [FileOutputFormat.MANIFEST, FileOutputFormat.UNSPECIFIED, FileOutputFormat.PARQUET_TAR]
)
def test_single_file_rejects_invalid_format(format):
    """Single-file declarations reject manifest and unsupported registration formats."""
    with pytest.raises(ValueError, match="output_format"):
        ex.single_file_extractor(lambda ctx: None, output_format=format)


def test_explicit_single_file_format_and_error_mapping(tmp_path):
    """Registered format mismatch fails before extraction and uses the declared error policy."""

    @ex.single_file_extractor(
        output_format=FileOutputFormat.CSV, default_timestamp_column="time", default_timestamp_type="epoch_seconds"
    )
    @ex.error(ex.ExtractorError, code="FORMAT", exit_code=65, message="Output format mismatch")
    def extract(ctx):
        raise AssertionError("format mismatch must fail before callback")

    assert extract.registration_kwargs()["output_format"] is FileOutputFormat.CSV
    with pytest.raises(SystemExit) as error:
        extract.run(
            env={
                "OUTPUT_DIR": str(tmp_path),
                "_NOMINAL_OUTPUT_FORMAT": "PARQUET",
            },
            termination_log_path=tmp_path / "termination",
        )
    assert error.value.code == 65


@pytest.mark.parametrize(
    "converter,expected",
    [
        (bool, registry_pb2.ParameterType(boolean=registry_pb2.BooleanParameterType())),
        (int, registry_pb2.ParameterType(integer=registry_pb2.IntegerParameterType())),
        (float, registry_pb2.ParameterType(double=registry_pb2.DoubleParameterType())),
        (str, registry_pb2.ParameterType(string=registry_pb2.StringParameterType())),
        (
            ex.IntRange(min=0, max=3),
            registry_pb2.ParameterType(integer=registry_pb2.IntegerParameterType(minimum=0, maximum=3)),
        ),
        (ex.FloatRange(min=2**54), registry_pb2.ParameterType(double=registry_pb2.DoubleParameterType(minimum=2**54))),
        (ex.FloatRange(max=1.5), registry_pb2.ParameterType(double=registry_pb2.DoubleParameterType(maximum=1.5))),
        (ex.Choice(["a", "b"]), registry_pb2.ParameterType(enum=registry_pb2.EnumParameterType(values=["a", "b"]))),
    ],
)
def test_registration_preserves_parameter_contract(
    converter: Callable[[str], object], expected: registry_pb2.ParameterType
) -> None:
    """Persist decorator types and constraints and reconstruct the same contract on image lookup."""

    @ex.manifest_extractor(default_timestamp_column="time", default_timestamp_type="epoch_seconds")
    @ex.parameter("value", type=converter)
    def extract(ctx, value):
        pass

    [parameter] = extract.registration_kwargs()["parameters"]
    msg = parameter._to_proto()
    assert msg.type == expected
    restored = FileExtractionParameter._from_proto(msg)
    assert restored == parameter
    assert restored.type is ExtractorParameterKind(expected.WhichOneof("kind"))


def test_custom_range_subclass_keeps_its_own_conversion_contract() -> None:
    """A subclass can change conversion, so it owns validation at runtime."""

    class CustomRange(ex.IntRange):
        def __call__(self, raw: str) -> int:
            return len(raw)

    declaration = ex.parameter("value", type=CustomRange())
    assert declaration.spec.type is None
    assert declaration.converter("four") == 4


@pytest.mark.parametrize(
    "converter",
    [ex.IntRange(min=10**18), ex.FloatRange(min=2**53 + 1), ex.Choice(map(str, range(65))), ex.Choice(["x" * 256])],
)
def test_unrepresentable_constraints_stay_in_the_extractor(converter: Callable[[str], object]) -> None:
    """Valid Python converters can still run when the registry cannot express their constraints."""
    declaration = ex.parameter("value", type=converter)
    assert not declaration.spec._to_proto().HasField("type")
    with pytest.raises(ex.BadParameter):
        declaration.converter("-1")


def test_registration_preserves_inclusive_registry_limits() -> None:
    """Registry limits include both integer endpoints and count Unicode code points."""
    limit = 2**53 - 1
    bounds = ex.parameter("n", type=ex.IntRange(min=-limit, max=limit)).spec._to_proto().type.integer
    assert (bounds.minimum, bounds.maximum) == (-limit, limit)
    choices = ["🛰" * 255, *map(str, range(63))]
    registered = ex.parameter("mode", type=ex.Choice(choices)).spec._to_proto()
    assert list(registered.type.enum.values) == choices
