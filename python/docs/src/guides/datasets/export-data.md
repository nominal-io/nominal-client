---
myst:
  html_meta:
    description: "Read channel data into DataFrames, export it in batches to CSV or Parquet, or download stored files."
---

# Export data

{.lead}
Read channel data into a DataFrame, export long time ranges in batches, or download the files a dataset was built from.

To download data from the terminal instead, see [Download data](/guides/cli/downloading-data.md).

```{include} /guides/_snippets/connect-the-client.md
```

## Read a dataset into pandas

{py:func}`~nominal.thirdparty.pandas.datasource_to_dataframe` returns a DataFrame indexed by timestamp, with one column per channel:

```python
from nominal.thirdparty.pandas import datasource_to_dataframe

dataset = client.get_dataset("<DATASET_RID>")
df = datasource_to_dataframe(dataset, channel_exact_match=["temperature"], start="2026-09-10T14:38:00Z")
```

Leave out the filters to read all supported channels. The client skips unsupported types with a warning during channel searches. If you pass an unsupported channel in `channels`, the call raises `ValueError`. `start` and `end` also take datetimes and epoch nanoseconds.

Both `datasource_to_dataframe` and {py:func}`~nominal.thirdparty.pandas.channel_to_series` use the [Polars exporter](#how-an-export-runs) in your selected workspace. Small numeric batches can return directly through SQL. Stored channels with one matching tag set retain integer counters and strings such as `"NA"`. Log channels return message text. Other sources use compute.

```{note}
If you're upgrading from CSV exports, select a workspace and ask your administrator to configure object storage for export jobs. This also applies when you read a single channel. Failed exports now raise an error, so you can retry the whole selection.

Remove the deprecated `enable_gzip` argument from calls to `datasource_to_dataframe` and `channel_to_series`. Passing either `True` or `False` emits a `UserWarning` and has no effect on the export.
```

If two datasets each have an `rpm` channel, passing both in `channels` returns two `rpm` columns in the order requested. Use `df.iloc[:, 0]` and `df.iloc[:, 1]` to distinguish them. For repeated names and for `channel_to_series`, use `tags` to select one tag set if a channel expands into multiple columns.

If SQL returns several samples for one channel at the same timestamp, `datasource_to_dataframe` raises `ValueError` when you read it alongside other channels. For example, two log messages might share a nanosecond. Read that channel separately with `channel_to_series` to keep both messages.

For charts of long recordings, read fewer points with [Decimate data](/guides/datasets/decimating-data.md).

## Export in batches

{py:class}`~nominal.thirdparty.polars.polars_export_handler.PolarsExportHandler` yields Polars DataFrames one time window at a time, so long exports don't need to fit in memory.
This example writes a run's `temperature` and `speed` channels to Parquet:

```python
import time
from datetime import timedelta
from pathlib import Path

from nominal.thirdparty.polars.polars_export_handler import PolarsExportHandler

run = client.get_run("<RUN_RID>")
dataset = run.get_dataset("telemetry")
channels = [dataset.get_channel("temperature"), dataset.get_channel("speed")]
end = run.end or time.time_ns()  # a run that's still going has no end

out = Path("exports") / run.rid
out.mkdir(parents=True, exist_ok=True)
for i, df in enumerate(
    PolarsExportHandler(client).export(channels, start=run.start, end=end, batch_duration=timedelta(minutes=10))
):
    df.write_parquet(out / f"batch_{i:04d}.parquet")  # or df.write_csv(...)
```

`start` and `end` are integer epoch nanoseconds.
For data on the run's asset, get the dataset with {py:meth}`~nominal.core.Asset.get_dataset` instead, as in [Runs](/guides/runs.md#create-a-run-from-datasets).

The handler is experimental. Before you rely on an export, check that:

- Your client has a selected workspace. Configure export storage for batches that need asynchronous jobs.
- Your channels are `DOUBLE`, `INT`, `STRING` or `LOG`. The handler skips other types with a warning.
- Your code handles a failure part-way through. Iteration raises if a query, job or download fails. Batches yielded before the failure are still valid.

### How an export runs

The handler splits the time range into windows and yields them in order.
Each window contains one or more batches. A batch covers up to 256 channels of one dataset by default and reads them in one of two ways:

| Path | Used for | Result |
| --- | --- | --- |
| Raw SQL | Full-resolution channels of a stored dataset that match one tag set in the window | Each channel's own timestamps and stored value type |
| Compute | Decimated exports, derived or external datasets, datasets with a default aggregation, and channels with unresolved series or multiple tag sets | Values in the reported type, using the service's grouping |

A channel can span several ingest files and still have one set of tags. When tags vary, the handler checks each window and can still use SQL if only one series matches there. When several match, compute can combine samples at the same timestamp into one value or return extra columns named `<channel>_<tag values>`. A joined export raises `ValueError` if an extra column has the same name as a requested channel, even if that channel has no samples. Pass `tags={"unit": "a"}` to read a specific series.

For a batch stored entirely as integers or entirely as doubles, the client reads up to an estimated six million samples directly as Arrow. It reuses an existing sample count when possible. Otherwise it counts up to six million and one matching rows. Only the count is capped. If the SQL service rejects a result for exceeding its size limit, the client discards the partial result and retries the full batch as a Parquet job. Other query errors propagate.

Larger SQL batches, strings, log messages, mixed numeric storage and queries too long to encode channel IDs use Parquet jobs. Compute jobs return Arrow files. Nothing is requested until you read the first DataFrame. The client polls each job for up to one hour. If a job is still pending, iteration raises `TimeoutError` with the job ID. The limit applies separately to each job and excludes the file download.

Closing the iterator stops the client from waiting. An in-flight request can finish in the background, and jobs already submitted can continue on the server after a timeout or early close.

### Choose the window size

`batch_duration` sets the time each window covers. If you leave it out, the handler chooses:

| Export | Window |
| --- | --- |
| `join_batches=False` at full resolution, with every channel eligible for raw SQL | Five minutes by default. The handler uses two minutes if a channel mixes integer and floating-point storage or matches multiple series without a confirmed single tag set. |
| Any other export | Sized from sampled channel rates to hold about 25 million samples. |

For long, sparse exports, the handler can widen the five-minute window to target one million samples. It checks counts for up to 200 numeric channels with one series each when the range exceeds four minutes per worker (32 minutes with eight workers). Incomplete counts leave the window at five minutes.

Set `points_per_dataframe` to change the sample target. Setting it also switches the first kind of export to rate-based sizing.

For a sparse recording, two samples a nanosecond apart can make the peak rate look high. When every channel has one raw series with a stable storage type and complete counts, the handler uses one window if the entire export fits the target. For joined frames, this check allows for nulls by assuming every sample has a different timestamp.

Set `points_per_request` to give each job its own sample budget. The handler then estimates how many samples each channel contributes, packs channels into jobs within the budget, and splits a channel that exceeds the budget on its own into shorter jobs. This applies with or without `batch_duration`, and raises `RuntimeError` before any job starts if a channel can't be sized. Without a budget, rate-based sizing raises only when no channel can be sized. For a raw channel that matches one series, the handler uses observed sample counts and timestamps to place job boundaries inside bursts. The budget is approximate. Uneven sampling within a summary bucket or many samples at the same timestamp can put a job over budget.

Joined exports work on two adjacent windows at once. With `join_batches=False`, spare workers start later windows when a window has only a few jobs. Use `num_workers` to tune concurrency for your deployment and available memory.

### Timestamps and value types

- The default epoch timestamps are `Float64`. Use `timestamp_type="iso_8601"` for UTC datetimes with nanosecond precision.
- Batches outer-join channels on timestamp by default, so missing values are nulls.
- Raw SQL returns the stored value type. A channel reported as `DOUBLE` can hold signed integers, and its frames then keep `Int64` values, including counters above `2**53`.
- If a numeric conversion rounds or truncates a sample, the client returns the converted value and logs a warning naming the channel and both types. For example, a compute result of `0.9` for an `INT` channel becomes `0`. A value outside the `Int64` range still raises `ValueError` because converting it would replace the sample with a null.
- Compute uses the reported channel type. The service can round integers above `2**53` for a `DOUBLE` channel before the client receives them. The client can't detect that rounding. For exact counters, use full resolution and filter to one tag set.
- Raw SQL raises `ValueError` before any job starts if the available point tables cannot represent the stored type losslessly. This includes `UINT64` and channels that contain both strings and numbers.
- If a channel changes between signed integers and floats, a window that contains both uses `Float64`. The client warns if this rounds any integers. Select a tag or a window that isolates one storage type to export those samples separately.
- A joined export raises `ValueError` if a raw channel has several samples at the same timestamp. Use `join_batches=False` for that data.

### Identify the source dataset

Frames carry channel names without a source dataset RID. If the requested names are unique, keep a lookup alongside the export:

```python
source_by_channel = {channel.name: channel.data_source for channel in channels}
```

Suppose two datasets both have an `rpm` channel. With the default `join_batches=True`, requesting both raises `ValueError` on the first iteration, before any export job starts. With `join_batches=False`, both datasets can yield a frame with an `rpm` column. Time windows arrive in order, but jobs within each window can finish in any order. To retain the source for same-named channels, export each dataset separately and label its output:

```python
handler = PolarsExportHandler(client)
for dataset in (engine_dataset, pump_dataset):
    folder = out / dataset.rid
    folder.mkdir(parents=True, exist_ok=True)
    for i, frame in enumerate(handler.export([dataset.get_channel("rpm")], start=run.start, end=end)):
        frame.write_parquet(folder / f"batch_{i:04d}.parquet")
```

### Export channels with different sample rates

For hundreds of slow channels alongside a few high-rate channels, pass all the channels in one call with `join_batches=False`. Within each raw SQL job and time window, channels with identical timestamps share a frame. A dropped sample or a clock offset can put two channels of the same nominal rate into separate frames. Each frame contains only channels with samples in that window. Compute jobs yield one frame per job.

Four 10 kHz channels contribute 12 million samples per five-minute window. To reduce peak memory, set `batch_duration=datetime.timedelta(minutes=2)` for 4.8 million samples from those channels per window, or lower `num_workers`. For long, sparse recordings, a longer `batch_duration` can put hours of data in a single job.

```python
frames = PolarsExportHandler(client).export(
    channels,
    start=run.start,
    end=end,
    join_batches=False,
    timestamp_type="iso_8601",
)
for i, frame in enumerate(frames):
    frame.write_parquet(out / f"native_{i:04d}.parquet")
```

### Tune an export

Enable the Polars export logger to see the planned window duration, channel groups and worker count. Each completed download reports its SQL or compute source, seconds from submission until the result was observed ready, transferred bytes and download seconds. The handler also logs the estimated frame bytes returned by each channel group before joining. Peak process memory includes concurrent groups and temporary allocations.

```python
import logging

logging.basicConfig()
logging.getLogger("nominal.thirdparty.polars").setLevel(logging.DEBUG)
```

| What you observe | What to try |
| --- | --- |
| Many small files and most time spent waiting for jobs | Increase `batch_duration` to put more samples in each job. |
| Large files or high peak memory | Shorten `batch_duration`, or reduce `num_workers` to hold fewer downloads and frames at once. |
| Wide joined frames with many nulls | Use `join_batches=False` if the consumer can process native clocks independently. |
| Window sizes should follow an estimated number of samples | Set `points_per_dataframe` and omit `batch_duration`. Use `points_per_request` if each job also needs its own target. |

Compare the same channels and time range on the same connection. This example streams each result and reports both time to first frame and total elapsed time:

```python
from datetime import timedelta
from time import perf_counter

for duration in (None, timedelta(minutes=2)):
    started = perf_counter()
    first = None
    for frame in PolarsExportHandler(client).export(
        channels, run.start, end, batch_duration=duration, join_batches=False
    ):
        if first is None:
            first = perf_counter() - started
    print(duration, "first frame (s)", first, "total (s)", perf_counter() - started)
```

## Filter by tags

A run or asset can select part of a dataset by [tags](/guides/streaming/overview.md#add-tags-to-filter-data-in-a-run-or-asset).
Exports don't apply that selection automatically, so pass the same tags. For derived datasets, the client checks tags added by the definition with compute. A channel without a matching series can then be skipped without losing the other channels.

```python
for df in PolarsExportHandler(client).export(channels, start=run.start, end=end, tags={"test_id": "flight-042"}):
    print(df.head())
```

## Download stored files

{py:meth}`~nominal.core.Dataset.search_files` finds the files whose time range overlaps an interval, and {py:meth}`~nominal.core.DatasetFile.download` saves each whole file:

```python
for file in dataset.search_files(start=run.start, end=run.end):
    out = Path("downloads") / file.id  # one folder per file, as names can repeat
    out.mkdir(parents=True, exist_ok=True)
    file.download(out)
```

Downloads include samples outside the interval.
For the inputs an [extractor](/guides/extractors/overview.md) processed, use {py:meth}`~nominal.core.DatasetFile.download_original_files`.

To query data with SQL, see the [SQL interface](https://docs.nominal.io/developers/sql/overview).
