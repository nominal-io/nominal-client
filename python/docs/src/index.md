---
myst:
  html_meta:
    description: "Guides, examples and reference for the Nominal Python Client."
---

# Nominal Python Client

{.lead}
An Open-source Python library for working with the [Nominal](https://nominal.io) platform.  It allows you to automate data upload, streaming, and retrieval. 

```{raw} html
<a class="nominal-discord" href="https://discord.gg/9jsv3SreJA" target="_blank" rel="noopener noreferrer"><svg viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="M20.317 4.3698a19.7913 19.7913 0 00-4.8851-1.5152.0741.0741 0 00-.0785.0371c-.211.3753-.4447.8648-.6083 1.2495-1.8447-.2762-3.68-.2762-5.4868 0-.1636-.3933-.4058-.8742-.6177-1.2495a.077.077 0 00-.0785-.037 19.7363 19.7363 0 00-4.8852 1.515.0699.0699 0 00-.0321.0277C.5334 9.0458-.319 13.5799.0992 18.0578a.0824.0824 0 00.0312.0561c2.0528 1.5076 4.0413 2.4228 5.9929 3.0294a.0777.0777 0 00.0842-.0276c.4616-.6304.8731-1.2952 1.226-1.9942a.076.076 0 00-.0416-.1057c-.6528-.2476-1.2743-.5495-1.8722-.8923a.077.077 0 01-.0076-.1277c.1258-.0943.2517-.1923.3718-.2914a.0743.0743 0 01.0776-.0105c3.9278 1.7933 8.18 1.7933 12.0614 0a.0739.0739 0 01.0785.0095c.1202.099.246.1981.3728.2924a.077.077 0 01-.0066.1276 12.2986 12.2986 0 01-1.873.8914.0766.0766 0 00-.0407.1067c.3604.698.7719 1.3628 1.225 1.9932a.076.076 0 00.0842.0286c1.961-.6067 3.9495-1.5219 6.0023-3.0294a.077.077 0 00.0313-.0552c.5004-5.177-.8382-9.6739-3.5485-13.6604a.061.061 0 00-.0312-.0286zM8.02 15.3312c-1.1825 0-2.1569-1.0857-2.1569-2.419 0-1.3332.9555-2.4189 2.157-2.4189 1.2108 0 2.1757 1.0952 2.1568 2.419 0 1.3332-.9555 2.4189-2.1569 2.4189zm7.9748 0c-1.1825 0-2.1569-1.0857-2.1569-2.419 0-1.3332.9554-2.4189 2.1569-2.4189 1.2108 0 2.1757 1.0952 2.1568 2.419 0 1.3332-.946 2.4189-2.1568 2.4189Z"/></svg><span>Join us on Discord</span></a>
```

## Intro
Once you [install](/guides/install.md) the library  and set-up your [API keys](/guides/api-keys-setup.md), you can easily upload data to Nominal.

```python
from nominal.core import NominalClient

client  = NominalClient.from_profile("default")
asset   = client.get_or_create_asset_by_properties({"serial": "SN42"}, name="Test stand SN42")
dataset = asset.get_or_create_dataset("primary")
file    = dataset.add_tabular_data("run.csv", timestamp_column="time", timestamp_type="iso_8601")  # your CSV
file.poll_until_ingestion_completed()  # raises NominalIngestError if the ingest fails
print(asset.nominal_url)
```

## Let's go

::::{grid} 1 1 2 2
:gutter: 2

:::{grid-item-card} {octicon}`key` API keys setup
:link: guides/api-keys-setup
:link-type: doc

Create an API key and save it as a profile.
:::
:::{grid-item-card} {octicon}`rocket` Quickstart
:link: guides/quickstart
:link-type: doc

Upload a file, stream data, mark a run and read it back.
:::



:::{grid-item-card} {octicon}`code` Examples
:link: examples/index
:link-type: doc

Full, runnable scripts.
:::

:::{grid-item-card} {octicon}`book` Reference
:link: ref/index
:link-type: doc

Every class, function and `nom` command.
:::
::::

 
```{toctree}
:hidden:
:caption: Get started

Overview <self>
Install <guides/install>
API keys setup <guides/api-keys-setup>
Quickstart <guides/quickstart>
```

```{toctree}
:hidden:
:caption: Tutorials

Upload and stream tutorial <guides/longstart>
Data integration tutorial <guides/data-integration-tutorial>
```

```{toctree}
:hidden:
:caption: CLI

Overview <guides/cli/overview>
Download data <guides/cli/downloading-data>
Instrumentation sheets <guides/cli/instrumentation-sheets>
```

```{toctree}
:hidden:
:caption: Datasets

Overview <guides/datasets/overview>
CSV <guides/datasets/csv>
Journal JSON <guides/datasets/journal-json>
HDF5 <guides/datasets/hdf-5>
PX4 <guides/datasets/px-4>
Export data <guides/datasets/export-data>
Decimate data <guides/datasets/decimating-data>
Channels and data types <guides/datasets/channels>
Avro streams <guides/datasets/avro-streams>
```

```{toctree}
:hidden:
:caption: Concepts

Runs <guides/runs>
Assets <guides/assets>
Asset types <guides/assets/asset-types>
Workbooks <guides/workbooks>
Events <guides/events>
Analyst skills <guides/skills>
```

```{toctree}
:hidden:
:caption: Stream

Overview <guides/streaming/overview>
Logs <guides/streaming/logs>
```

```{toctree}
:hidden:
:caption: Auto-flag events

Authoring checklists as code <guides/checklists/authoring>
Data review <guides/checklists/data-review>
Trigger alerts <guides/checklists/streaming-checklists>
```

```{toctree}
:hidden:
:caption: Video

Video ingest <guides/video/video-ingest>
MCAP video ingest <guides/video/mcap-video-ingest>
Live video streaming <guides/video/live-video-streaming>
Chart animations <guides/video/chart-animations>
Object identification <guides/video/object-identification>
```

```{toctree}
:hidden:
:caption: Drives

Overview <guides/drives/overview>
```

```{toctree}
:hidden:
:caption: Ingest guides

Ingest jobs <guides/ingest/ingestion-jobs>
File extractors <guides/extractors/overview>
```


<!-- Examples section: the gallery page, then every page in examples/ except that index -->

```{toctree}
:hidden:
:caption: Examples
:glob:

Gallery <examples/index>
examples/*
```

```{toctree}
:hidden:
:caption: Reference
:maxdepth: 2

Overview <ref/index>
Core <ref/core/index>
Timestamps <ref/ts/index>
Exceptions <ref/exceptions>
```

```{toctree}
:hidden:
:caption: Command Line
:maxdepth: 1

nom CLI <ref/cli>
```

```{toctree}
:hidden:
:caption: Experiments
:maxdepth: 1

ref/experimental/analyst
ref/experimental/compute
ref/experimental/compute-as-code
ref/experimental/derived_datasets
ref/experimental/extractors
ref/experimental/drives
ref/experimental/ingest
ref/experimental/migration
ref/experimental/spatial
ref/experimental/video
ref/experimental/video_processing
```

```{toctree}
:hidden:
:caption: Third-Party Integrations
:maxdepth: 1

ref/ibis/index
ref/thirdparty/matlab
ref/thirdparty/pandas
ref/thirdparty/polars
ref/thirdparty/tdms
```

```{toctree}
:hidden:
:caption: Releases

ref/changelog
```

```{toctree}
:hidden:
:caption: Project

contributing
license
```
