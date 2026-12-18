# Fallback file

{.lead}
A fallback file saves the points a stream couldn't send to Nominal. If one is generated, upload it to the same dataset when the network is back.

## Add a fallback file

By default, the stream saves a batch to disk after a Core request fails. A full upload queue slows down producers. To save overflow to disk as well, enable [spill on full](#spill-on-full).

The first failed or spilled batch creates the file. The stream adds its start time (UTC) to the file name. For example, `fallback.avro` becomes `fallback_20260101_120000.avro`.

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

```rust
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;

// Load the API key and base URL that API Keys Setup saved
let config = nominal::Config::load()?;
let profile = config.get_profile("default").ok_or("no profile named default")?;
let token = BearerToken::new(profile.token())?;
let dataset = ResourceIdentifier::new("<ri.catalog.instance.dataset.identifier>")?;

let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_options(NominalStreamOpts::default().with_base_api_url(profile.base_url()))
    .with_file_fallback("fallback.avro")
    .build();
```
:::

:::{tab-item} Python
:sync: python

```python
from pathlib import Path

from nominal.config import NominalConfig
from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts

# Load the API key and base URL that API Keys Setup saved
profile = NominalConfig.from_yaml().get_profile("default")

stream = (
    NominalDatasetStream(auth_header=profile.token, opts=PyNominalStreamOpts(base_api_url=profile.base_url))
    .with_core_consumer("<ri.catalog.instance.dataset.identifier>")
    .with_file_fallback(Path("fallback.avro"))
)
```
:::
::::

## Spill on full

For live capture, you can keep recording while the upload queue is full. Enable this on a Core stream with a fallback file.

- In Rust, chain `.with_spill_on_full(true)` after `.with_file_fallback("fallback.avro")`.
- In Python, use `.with_file_fallback(Path("fallback.avro"), spill_on_full=True)`.

Each new batch goes to Core if the queue has space. Otherwise a dedicated worker writes it to the same Avro file as failed requests. The disk worker can hold one waiting batch in addition to the one being written. When both queues are full, batching waits for either destination to accept work. Setting `max_buffered_requests` to zero allows live delivery only when an upload worker is ready to receive a batch.

Live uploads resume automatically as space opens. Spilled batches stay on disk and can appear out of timestamp order alongside failed requests. Close the stream before uploading the file to the original dataset. Monitor stream errors for disk write failures.

## Upload the file

When the network is back, upload the file with nomctl, installed in step 2 of the [API Keys setup](../api-keys-setup.md).

```shell
nomctl --profile default ingest avro-stream --dataset <ri.catalog.instance.dataset.identifier> fallback_20260101_120000.avro
```

To upload it from Rust or Python, see [Upload a file to Nominal](files.md#upload-a-file-to-nominal).
