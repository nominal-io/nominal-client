"""Resolve declared file inputs and scalar settings into callback arguments."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import partial
from typing import Callable, ParamSpec, Self

from nominal.core.container_image import (
    ExtractorParameterKind,
    FileExtractionInput,
    FileExtractionParameter,
    _UnsupportedParameterConstraint,
)
from nominal.exceptions import ExtractorError
from nominal.experimental.extractor._definition import _MISSING, _declare, _DeclaredCallback, _Missing
from nominal.experimental.extractor.context import ExtractorContext
from nominal.experimental.extractor.types import BadParameter, Choice, FloatRange, IntRange, _boolean

logger = logging.getLogger(__name__)

_P = ParamSpec("_P")


@dataclass(frozen=True)
class _Input:
    """Bind one callback argument to a registered file input.

    The same declaration attaches to the callback, supplies registration metadata, and resolves
    a mounted file at runtime. It owns optional-file handling and rejects supplied non-file paths.
    """

    argument: str
    spec: FileExtractionInput

    def resolve(self, ctx: ExtractorContext) -> object:
        path = ctx._resolve_input(self.spec.environment_variable, optional=not self.spec.required, envvar_only=True)
        if path is not None and not path.is_file():
            raise ExtractorError(f"input {self.argument!r} ({self.spec.environment_variable}) is not a file")
        logger.debug(
            "%s input %s is %s",
            "required" if self.spec.required else "optional",
            self.argument,
            "omitted" if path is None else "resolved",
        )
        return path

    def __call__(self, fn: Callable[_P, None]) -> _DeclaredCallback[_P]:
        callback = _declare(fn)
        callback.arguments = (self, *callback.arguments)
        return callback


def _validate_default(converter: Callable[[str], object], default: object) -> None:
    """Check a concrete default without invoking the converter."""
    if isinstance(converter, (Choice, IntRange, FloatRange)):
        converter._validate(default)
    elif converter is str and not isinstance(default, str):
        raise TypeError("string parameter default must be a string")
    elif converter is bool and not isinstance(default, bool):
        raise TypeError("boolean parameter default must be a boolean")


@dataclass(frozen=True)
class _Parameter:
    """Bind one callback argument to a registered scalar setting and its conversion policy.

    Requiredness, an already-converted default, and the converter travel with the registration
    spec. Resolution distinguishes absence from an empty value and sanitizes ValueError/TypeError
    before the runner applies error mappings.
    """

    argument: str
    spec: FileExtractionParameter
    converter: Callable[[str], object]
    default: object
    constraint_error: str | None = None

    @classmethod
    def from_declaration(
        cls,
        argument: str,
        *,
        name: str,
        variable: str,
        description: str | None,
        declared_type: Callable[[str], object] | _Missing,
        default: object,
    ) -> Self:
        """Build the registration spec and runtime converter from one declaration."""
        if declared_type is _MISSING:
            inferred = type(default)
            declared_type = inferred if inferred in (str, int, float, bool) else str

        converter = declared_type
        if converter is int:
            converter = IntRange()
        elif converter is float:
            converter = FloatRange()

        if default is not _MISSING and default is not None:
            _validate_default(converter, default)

        create = partial(
            FileExtractionParameter.create, name, variable, description=description, required=default is _MISSING
        )
        # A subclass may override conversion, so only publish exact built-in contracts.
        try:
            match converter:
                case _ if type(converter) is Choice:
                    spec = create(type=ExtractorParameterKind.ENUM, values=converter.choices)
                case _ if type(converter) is IntRange:
                    spec = create(type=ExtractorParameterKind.INTEGER, minimum=converter.min, maximum=converter.max)
                case _ if type(converter) is FloatRange:
                    spec = create(type=ExtractorParameterKind.DOUBLE, minimum=converter.min, maximum=converter.max)
                case _ if converter is str:
                    spec = create(type=ExtractorParameterKind.STRING)
                case _ if converter is bool:
                    spec = create(type=ExtractorParameterKind.BOOLEAN)
                    converter = _boolean
                case _ if callable(converter):
                    spec = create()
                case _:
                    raise TypeError("parameter type must be callable")
        except _UnsupportedParameterConstraint as error:
            logger.debug("declared %s as untyped because its constraints exceed registry limits", variable)
            return cls(argument, create(), converter, default, constraint_error=str(error))
        return cls(argument, spec, converter, default)

    def resolve(self, ctx: ExtractorContext) -> object:
        raw = ctx._resolve_param(self.spec.environment_variable, envvar_only=True)
        if raw is None:
            if self.default is _MISSING:
                raise ExtractorError(
                    f"required parameter {self.argument!r} ({self.spec.environment_variable}) is not set"
                )
            logger.debug("using default for parameter %s", self.argument)
            return self.default
        try:
            logger.debug(
                "converting supplied parameter %s as %s",
                self.argument,
                self.spec.type.value if self.spec.type is not None else "untyped (runtime converter)",
            )
            return self.converter(raw)
        except BadParameter as error:
            raise ExtractorError(
                f"cannot convert parameter {self.argument!r} ({self.spec.environment_variable}): {error}"
            ) from None
        except (ValueError, TypeError):
            # Converter messages may contain credentials or other private parameter values.
            raise ExtractorError(
                f"cannot convert parameter {self.argument!r} ({self.spec.environment_variable})"
            ) from None

    def __call__(self, fn: Callable[_P, None]) -> _DeclaredCallback[_P]:
        callback = _declare(fn)
        callback.arguments = (self, *callback.arguments)
        return callback
