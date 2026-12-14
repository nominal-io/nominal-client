"""Apply a locally-authored ``nominal.compute`` expression to a run/dataset's channels and return the result.

The expression's references (``nominal.compute.NumericSeries.Reference("a")``) are bound to concrete channels at
execution time via the compute ``Context``.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from contextlib import closing
from datetime import datetime
from typing import Any, BinaryIO, Mapping, cast

import pandas as pd
import polars as pl
from conjure_python_client import ConjureDecoder
from nominal_api import scout_compute_api, scout_dataexport_api

import nominal.compute
from nominal import ts
from nominal.core import NominalClient
from nominal.core.channel import Channel

_FlexibleTimestamp = str | datetime | ts.IntegralNanosecondsUTC


def _to_conjure_series(
    series: nominal.compute.NumericSeries | nominal.compute.CategoricalSeries,
) -> scout_compute_api.Series:
    """Convert a ``nominal.compute`` series expression into the ``scout_compute_api.Series`` the compute API expects."""
    wire_json = series.to_json()  # type: ignore[union-attr]
    if isinstance(series, nominal.compute.NumericSeries):
        numeric: scout_compute_api.NumericSeries = ConjureDecoder.do_decode(
            json.loads(wire_json), scout_compute_api.NumericSeries
        )
        return scout_compute_api.Series(numeric=numeric)
    enum: scout_compute_api.EnumSeries = ConjureDecoder.do_decode(json.loads(wire_json), scout_compute_api.EnumSeries)
    return scout_compute_api.Series(enum=enum)


def compute_series(
    client: NominalClient,
    expr: nominal.compute.NumericSeries | nominal.compute.CategoricalSeries,
    inputs: Mapping[str, Channel],
    start: _FlexibleTimestamp | None = None,
    end: _FlexibleTimestamp | None = None,
    *,
    tags_by_reference: Mapping[str, Mapping[str, str]] | None = None,
    name: str = "value",
    enable_gzip: bool = True,
) -> pd.Series[Any]:
    """Compute a derived series by applying a ``nominal.compute`` expression to a set of channels.

    Args:
        client: The NominalClient to compute with.
        expr: The compute-as-code expression to evaluate (numeric or categorical), typically authored in
            ``nominal.compute`` and imported from your own repository.
        inputs: Maps each reference name used in ``expr`` to the :class:`~nominal.core.channel.Channel` it should
            resolve to. Look these up from the run/dataset the caller wants to compute against.
        start: Start of the time range to compute over. Defaults to the earliest supported timestamp.
        end: End of the time range to compute over. Defaults to the latest supported timestamp.
        tags_by_reference: Optional tag filters, keyed by reference name (the same keys as ``inputs``) and then
            by tag key. Use this when the channel bound to a reference carries more than one tagged series.
            For example, ``tags_by_reference={"velocity": {"vehicle": "car_1"}}`` narrows the channel bound to
            reference ``"velocity"`` down to the series tagged ``vehicle=car_1``. References omitted from
            ``tags_by_reference`` are bound without a tag filter.
        name: Name for the returned series.
        enable_gzip: Accepted for compatibility. The client ignores this option.

    Returns:
        A ``pandas.Series`` of computed values named ``name``. The ``timestamp`` index uses UTC
        even when the series is empty.
    """
    request = _build_export_request(
        compute_node=_to_conjure_series(expr),
        inputs=inputs,
        start=start,
        end=end,
        tags_by_reference=tags_by_reference,
    )
    response = client._clients.dataexport.export_channel_data(client._clients.auth_header, request)
    # An empty direct export has no Arrow header. Nonempty streams use fixed field names.
    with closing(cast(BinaryIO, response)) as stream, tempfile.TemporaryFile() as file:
        shutil.copyfileobj(stream, file)
        if not file.tell():
            return pd.Series(name=name, index=pd.DatetimeIndex([], dtype="datetime64[ns, UTC]", name="timestamp"))
        file.seek(0)
        frame = pl.read_ipc_stream(file)
    clock = pd.to_datetime(frame["timestamp"].to_numpy(), unit="ns", utc=True).rename("timestamp")
    return pd.Series(frame["value"].to_numpy(), index=clock, name=name)


def _build_export_request(
    compute_node: scout_compute_api.Series,
    inputs: Mapping[str, Channel],
    start: _FlexibleTimestamp | None,
    end: _FlexibleTimestamp | None,
    tags_by_reference: Mapping[str, Mapping[str, str]] | None,
) -> scout_dataexport_api.ExportDataRequest:
    start_ts = ts._MIN_TIMESTAMP.to_api() if start is None else ts._SecondsNanos.from_flexible(start).to_api()
    end_ts = ts._MAX_TIMESTAMP.to_api() if end is None else ts._SecondsNanos.from_flexible(end).to_api()
    return scout_dataexport_api.ExportDataRequest(
        channels=scout_dataexport_api.ExportChannels(
            time_domain=scout_dataexport_api.ExportTimeDomainChannels(
                channels=[scout_dataexport_api.TimeDomainChannel(column_name="value", compute_node=compute_node)],
                merge_timestamp_strategy=scout_dataexport_api.MergeTimestampStrategy(
                    # only one series is exported, so there is nothing to merge
                    none=scout_dataexport_api.NoneStrategy(),
                ),
                output_timestamp_format=ts._to_export_timestamp_format(ts.Relative("nanoseconds", 0)),
            )
        ),
        start_time=start_ts,
        end_time=end_ts,
        context=_build_context(inputs, tags_by_reference),
        format=scout_dataexport_api.ExportFormat(arrow=scout_dataexport_api.Arrow()),
        resolution=scout_dataexport_api.ResolutionOption(
            undecimated=scout_dataexport_api.UndecimatedResolution(),
        ),
    )


def _build_context(
    inputs: Mapping[str, Channel],
    tags_by_reference: Mapping[str, Mapping[str, str]] | None = None,
) -> scout_compute_api.Context:
    """Bind each reference name to its channel (and any tags), so ``expr``'s ``Reference(name)`` nodes resolve."""
    tags = tags_by_reference or {}
    return scout_compute_api.Context(
        dataset_references={},
        variables={
            ref_name: scout_compute_api.VariableValue(channel=channel._to_channel_series(tags=tags.get(ref_name)))
            for ref_name, channel in inputs.items()
        },
        function_variables={},
    )
