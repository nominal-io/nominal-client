# Extractor authoring

```{include} ../../../../nominal/experimental/extractor/README.md
:start-line: 1
```

## Per-output units

`ManifestExtractorContext.add_tabular` and `add_avro_stream` accept `units=` maps from {term}`channel`
names to {term}`unit` symbols. Each declaration copies its map into that output's manifest entry;
units are output metadata, not image-registration settings. For direct file uploads, use
the [ingestion builder](ingest.md#channel-units-and-csv-rows).

## Typed arguments

{py:meth}`nominal.core.Dataset.add_containerized` and the ingestion builder accept string,
boolean, integer, and finite float arguments. Booleans become `"true"`/`"false"`; numbers
use `str`/`repr`, and strings are unchanged. Non-finite floats raise `ValueError` before upload.

Before uploading, the client fetches the active image and checks supplied arguments against its registered types,
bounds, and choices. For an integer parameter, `4` and `"4"` are valid and `"four"` raises
`ValueError`. Untyped parameters, unknown names, and empty strings for optional parameters pass
through to the extractor. A container can apply additional limits, such as Python's digit limit
when converting a decimal string to an integer. Register and activate a new image tag to add
types to an older image.

For extractors hosted in an external registry, use the ingestion builder. If the extractor lookup
returns no active image, the builder forwards the arguments for server-side validation.
{py:meth}`nominal.core.Dataset.add_containerized` requires an active image in the Nominal registry.

Use {py:meth}`nominal.core.FileExtractionParameter.create` to check a parameter before registering an image.

```python
from nominal.core import ExtractorParameterKind, FileExtractionParameter

mode = FileExtractionParameter.create(
    "Mode", "MODE", type=ExtractorParameterKind.ENUM, values=["fast", "precise"]
)
```

The factory copies the choices and checks the {py:class}`nominal.core.FileExtractionParameter`
limits immediately. If you use the dataclass constructor directly, registration checks
the constraints before uploading the image.

Use {py:data}`nominal.core.ExtractorArgument` to annotate values in an extractor argument mapping.

## API Reference

### Decorators

```{eval-rst}
.. include:: ../_summaries/nominal.experimental.extractor.decorators.rst
```

### Output contexts

```{eval-rst}
.. include:: ../_summaries/nominal.experimental.extractor.context.rst
```

### Parameter types

```{eval-rst}
.. include:: ../_summaries/nominal.experimental.extractor.types.rst
```

### Execution and registration

```{eval-rst}
.. include:: ../_summaries/nominal.experimental.extractor.runner.rst
```
