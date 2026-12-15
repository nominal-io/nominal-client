"""Catalog exports share the runtime declarations and respect the catalog wire contract."""

import json
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path

import pytest
import yaml

from nominal import ts
from nominal.experimental import extractor as ex

IDENTITY = dict(id="recording-extractor", version="1.2.0", display_name="Recording", description="Decode recordings")


def make_extractor(**options):
    @ex.manifest_extractor(
        default_timestamp_column="time", default_timestamp_type=options.pop("timestamp", "epoch_seconds")
    )
    @ex.input("recording", envvar=options.pop("envvar", "SOURCE"), file_suffixes=options.pop("suffixes", ["csv"]))
    @ex.parameter("stride", description="Sample stride", **options.pop("parameter", {"type": int, "default": 1}))
    @ex.error(
        ValueError,
        code=options.pop("code", "MALFORMED_INPUT"),
        exit_code=64,
        message=options.pop("message", "Recording is malformed"),
    )
    def convert(ctx, recording: Path, stride: int):
        raise AssertionError("export must not invoke the callback")

    assert not options
    return convert


def test_catalog_export_is_pure_serializable_and_independent():
    """Catalog and SDK exports share fallbacks and return independently mutable collections."""
    convert = make_extractor()
    expected = {
        **IDENTITY,
        "inputs": [{"environment_variable": "SOURCE", "file_filters": [{"suffix": "csv"}], "required": True}],
        "parameters": [
            {
                "environment_variable": "STRIDE",
                "name": "stride",
                "description": "Sample stride",
                "required": False,
                "type": "integer",
                "default": "1",
            }
        ],
        "output_file_format": "MANIFEST",
        "default_timestamp_metadata": {
            "series_name": "time",
            "timestamp_type": {"absolute": {"epoch_of_time_unit": {"time_unit": "SECONDS"}}},
        },
        "exit_code_mappings": [
            {"exit_code": 64, "code": "MALFORMED_INPUT", "message": "Recording is malformed", "retryable": False}
        ],
    }
    assert [asdict(mapping) for mapping in convert.registration_kwargs()["exit_code_mappings"]] == expected[
        "exit_code_mappings"
    ]
    actual = convert.catalog_manifest(**IDENTITY)
    assert json.loads(json.dumps(actual)) == expected
    actual["inputs"].clear()
    assert convert.catalog_manifest(**IDENTITY) == expected
    assert convert.registration_kwargs()["inputs"][0].environment_variable == "SOURCE"


class _VerboseFloat(float):
    def __repr__(self) -> str:
        return f"Scalar({float(self)})"


@pytest.mark.parametrize(
    "options,expected",
    [
        ({"type": str, "default": "text"}, {"required": False, "default": "text"}),
        (
            {"type": ex.Choice(["", "other"]), "default": ""},
            {"required": False, "type": "enum", "values": ["", "other"], "default": ""},
        ),
        ({"type": bool, "default": False}, {"required": False, "type": "boolean", "default": "false"}),
        ({"type": int, "default": 0}, {"required": False, "type": "integer", "default": "0"}),
        ({"type": float, "default": _VerboseFloat(1.25)}, {"required": False, "type": "double", "default": "1.25"}),
        ({"type": bool}, {"required": True, "type": "boolean"}),
        ({"default": 1}, {"required": False, "type": "integer", "default": "1"}),
        ({"type": str.strip, "default": " sample "}, {"required": False}),
        (
            {"type": ex.Choice(["fast", "precise"]), "default": "fast"},
            {"required": False, "type": "enum", "values": ["fast", "precise"], "default": "fast"},
        ),
        (
            {"type": ex.IntRange(min=0, max=10), "default": 0},
            {"required": False, "type": "integer", "minimum": 0, "maximum": 10, "default": "0"},
        ),
        (
            {"type": ex.FloatRange(max=_VerboseFloat(0.5)), "default": 0.25},
            {"required": False, "type": "double", "maximum": 0.5, "default": "0.25"},
        ),
        ({"type": ex.FloatRange(min=0)}, {"required": True, "type": "double", "minimum": 0.0}),
        ({"type": ex.IntRange(max=0), "default": None}, {"required": False, "type": "integer", "maximum": 0}),
        ({"default": "🛰" * 255}, {"required": False, "default": "🛰" * 255}),
        ({"type": len, "default": 0}, {"required": False}),
        ({"default": None}, {"required": False}),
    ],
)
def test_catalog_parameter_types_and_defaults(options, expected):
    """Export built-in types and wire defaults without guessing custom converter result types."""
    (parameter,) = make_extractor(parameter=options).catalog_manifest(**IDENTITY)["parameters"]
    assert yaml.safe_load(yaml.safe_dump(parameter)) == {
        "environment_variable": "STRIDE",
        "name": "stride",
        "description": "Sample stride",
        **expected,
    }


def test_catalog_choices_are_independent_yaml_strings() -> None:
    """Mutating exported choices leaves the next export and direct registration unchanged."""

    class Mode(str, Enum):
        ON = "on"
        OFF = "off"

    extractor = make_extractor(parameter={"type": ex.Choice(Mode)})
    choices = extractor.catalog_manifest(**IDENTITY)["parameters"][0]["values"]
    assert yaml.safe_load(yaml.safe_dump(choices)) == ["on", "off"]
    choices.clear()
    assert extractor.catalog_manifest(**IDENTITY)["parameters"][0]["values"] == ["on", "off"]
    assert extractor.registration_kwargs()["parameters"][0].values == ("on", "off")


@pytest.mark.parametrize(
    "converter,reason",
    [
        (ex.IntRange(min=2**53), "integer bounds"),
        (ex.FloatRange(max=2**53 + 1), "Double parameter bounds"),
        (ex.Choice(map(str, range(65))), "at most 64 choices"),
    ],
)
def test_catalog_rejects_constraints_that_direct_registration_leaves_untyped(
    converter: Callable[[str], object],
    reason: str,
) -> None:
    """Catalog authors must learn when the registry cannot represent a declared constraint."""
    extractor = make_extractor(parameter={"type": converter})
    assert extractor.registration_kwargs()["parameters"][0].type is None
    with pytest.raises(ValueError, match=f"stride.*{reason}"):
        extractor.catalog_manifest(**IDENTITY)


def test_string_enum_default_round_trips_through_catalog_yaml():
    class Mode(str, Enum):
        FAST = "fast"

    extractor = make_extractor(parameter={"type": str, "default": Mode.FAST})
    manifest = extractor.catalog_manifest(**IDENTITY)
    assert yaml.safe_load(yaml.safe_dump(manifest))["parameters"][0]["default"] == "fast"


@pytest.mark.parametrize("default", ["🛰" * 256, 10**255], ids=["unicode-string", "integer"])
def test_catalog_rejects_oversized_encoded_defaults(default):
    """Catalog export enforces the 255-code-point limit after encoding the default."""
    extractor = make_extractor(parameter={"default": default})
    with pytest.raises(ValueError, match="stride.*255"):
        extractor.catalog_manifest(**IDENTITY)


def test_double_default_must_fit_a_finite_double():
    extractor = make_extractor(parameter={"type": float, "default": 10**400})
    with pytest.raises(ValueError, match="stride.*finite double"):
        extractor.catalog_manifest(**IDENTITY)


@pytest.mark.parametrize(
    "change",
    [
        {"id": "Bad_ID"},
        {"version": "01.2.0"},
        {"display_name": ""},
        {"description": "x" * 1025},
    ],
)
def test_invalid_catalog_identity(change):
    """Malformed release identity is rejected before a manifest can be published."""
    with pytest.raises(ValueError):
        make_extractor().catalog_manifest(**(IDENTITY | change))


@pytest.mark.parametrize(
    "options,match",
    [
        ({"envvar": "source"}, "environment"),
        ({"suffixes": []}, "suffix"),
        ({"suffixes": [".csv"]}, "suffix"),
        ({"timestamp": ts.Relative("seconds", start=datetime(2026, 1, 1, tzinfo=UTC))}, "timestamp"),
        ({"timestamp": ts.Custom("yyyy-MM-dd")}, "timestamp"),
    ],
)
def test_catalog_restrictions_do_not_change_runtime_registration(options, match):
    """Catalog-only representability restrictions leave direct SDK registration available."""
    convert = make_extractor(**options)
    convert.registration_kwargs()
    with pytest.raises(ValueError, match=match):
        convert.catalog_manifest(**IDENTITY)


@pytest.mark.parametrize("same_fallback", [False, True])
def test_fallbacks_group_by_exit_code_or_reject_ambiguity(same_fallback):
    """Identical exit-code fallbacks coalesce and conflicting policies fail in both exports."""

    @ex.input("source", file_suffixes=["csv"])
    @ex.error(ValueError, code="BAD_INPUT", exit_code=64, message="Bad recording")
    def callback(ctx, source):
        pass

    first = ex.manifest_extractor(callback, default_timestamp_column="time", default_timestamp_type="iso_8601")
    callback = ex.error(OSError, code="BAD_INPUT" if same_fallback else "IO", exit_code=64, message="Bad recording")(
        callback
    )
    second = ex.manifest_extractor(callback, default_timestamp_column="time", default_timestamp_type="iso_8601")
    assert len(first.catalog_manifest(**IDENTITY)["exit_code_mappings"]) == 1
    if same_fallback:
        assert second.registration_kwargs() == first.registration_kwargs()
        assert second.catalog_manifest(**IDENTITY) == first.catalog_manifest(**IDENTITY)
    else:
        with pytest.raises(ValueError, match="exit.*64"):
            second.registration_kwargs()
        with pytest.raises(ValueError, match="exit.*64"):
            second.catalog_manifest(**IDENTITY)


@pytest.mark.parametrize(
    "options,match",
    [
        ({"message": ""}, "message"),
        ({"message": "x" * 513}, "message"),
        ({"code": "UNKNOWN"}, "reserved"),
        ({"code": "EXTRACTOR_UNSCHEDULABLE"}, "reserved"),
        ({"code": "bad-code"}, "code"),
    ],
)
def test_both_exports_reject_invalid_error_fallbacks(options, match):
    """SDK and catalog exports enforce the same error fallback contract."""
    convert = make_extractor(**options)
    with pytest.raises(ValueError, match=match):
        convert.registration_kwargs()
    with pytest.raises(ValueError, match=match):
        convert.catalog_manifest(**IDENTITY)


def test_generated_fallback_is_bounded_in_both_exports():
    """Long valid codes get bounded generated messages without changing their identity."""
    code = "A" * 513
    extract = make_extractor(code=code, message=None)
    [mapping] = extract.registration_kwargs()["exit_code_mappings"]
    assert mapping.code == code
    assert mapping.message == "A" + "a" * 511
    assert extract.catalog_manifest(**IDENTITY)["exit_code_mappings"] == [asdict(mapping)]
