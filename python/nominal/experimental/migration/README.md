# Resource Migration

> **NOTE:** This is an experimental tool; consult your Nominal representative before using.

A CLI to copy resources from one Nominal tenant to another.

## Features supported

1. Dataset file cloning: CSV, Parquet, and journal JSON
2. Asset cloning
3. Workbook Template cloning
4. Workbook cloning
5. Event cloning
6. Video cloning
7. Checklist cloning
8. Run cloning
9. Dataset retention policies, retention exemptions, and run locks (opt-in; see [Retention](#retention))

## One-time setup

Install the `nominal` package (>=1.135.0):

```sh
pip install "nominal>=1.135.0"
```

Add a named profile for each tenant you want to connect to. Use the base URL for your Nominal deployment
(e.g. `https://api.nominal.io/api` for standard cloud, `https://api.gov.nominal.io/api` for GovCloud):

```sh
nom config profile add <profile-name> \
  --base-url <your-nominal-base-url> \
  --workspace-rid <workspace-rid> \
  --token <api-key>
```

`prep` and `copy` scope the migration to the source profile's workspace, so the source profile must set
`--workspace-rid`. `copy` also fails if the config names an asset, workbook template, or checklist outside
that workspace.

## Commands

**`nom migrate prep`** — count in-scope resources and generate a starter config:

```sh
nom migrate prep \
  --profile SOURCE \
  --name my_migration \
  --output my_migration.yml
```

Pass `--add-label` once for each label to be added, for example `--add-label migrated --add-label batch-1`.
The labels are written to `add_labels` in the generated config.

Pass `--include-dataset-files` to count the ingested files on every in-scope dataset (datasets reached
through an asset plus standalone datasets) and set `include_dataset_files: true` in the generated config.
This lists files once per dataset, so prep takes longer on tenants with many datasets.

The generated config lists every non-archived dataset that has no data scope on a non-archived asset
under `standalone_dataset_rids`, so those datasets migrate too. This includes datasets whose only asset
is archived. Remove any you don't want to migrate.

Videos get the same treatment: every non-archived video that has no data scope on a non-archived asset
is listed under `standalone_video_rids`.

**`nom migrate copy`** — copy resources from a source tenant to a destination tenant:

```sh
nom migrate copy \
  --source-profile SOURCE \
  --destination-profile DEST \
  --config my_migration.yml
```

Optional flags:
- `--migration-state-path <path>` — path to load/save migration state JSON for resumable migrations.
  - Defaults to `migration_state.json` in the current directory.
  - On re-run, already-migrated resources are skipped so it is safe to resume after a failure.
  - Previous state files are automatically versioned (e.g. `migration_state.json` → `migration_state_v2.json`) so no history is lost.
- `--max-workers <n>` — number of assets/templates to migrate concurrently (default: 1). Start with 2–4
  workers and adjust based on performance and API rate limits.
- `--dry-run` — log what would be created without writing anything to the destination tenant or state file.
  Video files are evaluated through the real read path, so the end-of-run skip summary predicts what a
  real run would flag (unusable files, timing payloads) before any bytes move.

**Source-only dry run** — with `--dry-run`, `--destination-profile` is optional. Use this to estimate the
scope of a migration before a destination is configured:

```sh
nom migrate copy \
  --source-profile SOURCE \
  --config my_migration.yml \
  --dry-run \
  -v --no-color
```

It estimates scope and reports source-side problems in the end-of-run skip summary. It does not check that
the destination is ready (credentials, permissions, impersonation mappings, or the `set_to_demo_workbook`
sandbox check). A real copy requires `--destination-profile`.

**`nom migrate summary`** — summarize a migration as a markdown table. Fully offline: no profiles or
tokens required. Provide exactly one source:

```sh
# Offline size check from one or more config files (repeat the flag per file)
nom migrate summary --from-config my_migration.yml

# Tally what a dry run would create from a captured log
# (the "[DRY RUN] Would create ..." lines are INFO-level, so run copy with -v or -vv)
nom migrate copy ... --dry-run -vv 2>&1 | tee dry_run.log
nom migrate summary --from-log dry_run.log

# Count what a real migration created, from its state file
nom migrate summary --from-state migration_state.json
```

Pass `--output <path>` to also append the markdown to a file (e.g. `$GITHUB_STEP_SUMMARY` in CI).

## Understanding the config YAML

The config YAML determines what assets and standalone workbook templates, checklists, and datasets to migrate. All boolean fields
use YAML `true`/`false` values.

```yaml
migration:
  name: "my migration"
  include_dataset_files: false   # true to copy dataset file contents
  preserve_dataset_uuid: true    # true to keep dataset UUIDs identical across tenants
  add_labels:                    # optional: added to every resource the migration creates
    - migrated
  include_retention: false       # optional: true to copy dataset retention and run locks (needs destination org admin)
  source_asset_rids:
    - asset_rid: ri.scout.main.asset.<uuid>
  standalone_workbook_template_rids:
    - ri.scout.main.template.<uuid>
  standalone_checklist_rids:     # optional: clone checklist definitions, no asset/run required
    - ri.scout.main.checklist.<uuid>
  standalone_dataset_rids:       # optional: copy datasets that are not attached to any asset
    - ri.catalog.main.dataset.<uuid>
  standalone_video_rids:         # optional: copy videos that are not attached to any asset
    - ri.video.main.video.<uuid>
  impersonation:                 # optional: create resources as mapped destination users
    enabled: true
    unmapped_source_user_behavior: service_user
    source_to_destination_user_rids:
      ri.authn.source.user.<id>: ri.authn.dest.user.<id>
```

How it works:
1. For each source asset RID in `source_asset_rids`, the script will copy the asset and all linked resources — runs, workbooks, datasets, events, videos, and checklists — into the destination tenant.
2. For each workbook template RID in `standalone_workbook_template_rids`, the script will copy the workbook template into the destination tenant.
3. For each checklist RID in `standalone_checklist_rids`, the script will clone the checklist definition into the destination tenant. No run or execution is involved — the checklist's channel references resolve at execution time against whatever run it is later run against (the run must expose matching data-source ref names and channel names, plus tags if any).
4. For each dataset RID in `standalone_dataset_rids`, the script will copy the dataset into the destination tenant without attaching it to an asset. `include_dataset_files` and `preserve_dataset_uuid` apply to these datasets just as they do to datasets copied with an asset. A dataset listed here and also attached to a migrated asset is copied once.
5. For each video RID in `standalone_video_rids`, the script will copy the video and its files into the destination tenant without attaching it to an asset. These are skipped when `include_video` is `false`. A video listed here and also attached to a migrated asset is copied once.

Misc. configs:
1. `include_dataset_files` — if `true`, copies all dataset files attached to a dataset into the destination. Typically `true` for demo hydration and `false` for tenant migration (which relies on a separate Clickhouse backup).
2. `preserve_dataset_uuid` — if `true`, the dataset UUID is the same between source and destination. Typically `false` for demo hydration and `true` for tenant migration.
3. `add_labels` — optional list of labels added to every resource the migration creates (assets, datasets, runs, events, videos, workbooks, workbook templates, checklists, and attachments), alongside the resource's own source labels. Resources created by an earlier run of a resumed migration are not relabeled.
4. `impersonation` — optional block for creating migrated resources on behalf of mapped destination users. When enabled:
   - `source_to_destination_user_rids` maps source user RIDs to destination user RIDs.
   - The destination profile should be a service user with permission to impersonate destination users.
   - Resources whose source user has no mapping are created as the destination service user.
   - Checklist executions (data reviews) are re-executed as the mapped creator of the source data review, so `created_by` on the destination reflects the original executor.
   - The checklist assignee is translated through the same user mapping; an unmapped assignee falls back to the user creating the checklist (the impersonated author or the service user).

Dataset file migration re-uploads the stored source files and waits for ingestion at the destination.
Journal JSON and gzip-compressed journal JSON stream directly, without staging to disk.
This does not copy streamed data that has no stored source file. MCAP and ArduPilot Dataflash
dataset file migration remain unsupported.

Dataset and video migration remove the source upload's timestamp prefix and sanitize unsafe filename
characters, preserving the complete remaining name. Existing extensions, including compound, uppercase,
and repeated suffixes, are kept exactly: `data.csv.gz` stays `data.csv.gz`, and `logs.jsonl.jsonl` stays
`logs.jsonl.jsonl`. The client applies a default extension only when the name has none. Attachment
migration already passes the complete source title to the client and follows the same extension rule.
Unsafe characters are replaced before parsing the name. For legacy dataset keys, an encoded slash in
`run%2Fdata.csv` becomes `run_data.csv`, preserving both parts of the name.

For timestamp-based video uploads, supported video extensions (`.avi`, `.m2ts`, `.mkv`, `.mp4`, `.ts`)
select the matching upload MIME type (for example, `.mkv` uses `video/x-matroska`). Names with no extension
or an unrecognized extension retain the existing MP4 type default; an existing extension is still preserved exactly. This selects
upload metadata from the name and does not inspect or convert the video's contents.

## Retention

Set `include_retention: true` to copy retention settings after every asset has migrated. It is off by default.

The migration copies:
- Retention exemptions on each migrated dataset.
- Locks on each migrated run that is locked at the source. Locking a run creates its dataset exemptions at the destination, so exemptions the source created by locking a run are not copied separately.
- Retention policies that expire data. A dataset with no policy keeps its data forever, so there is nothing to copy for it.

It applies exemptions and run locks before any expiry policy. A dataset whose exemptions or run locks could not all be copied gets no expiry until a rerun copies them, so data the source protected is never exposed to deletion at the destination. A rerun also clears an expiry copied earlier if the source has since gone back to keeping data forever.

Requirements:
- The destination profile's user must be an organization admin. Retention changes ignore `impersonation` and use the destination profile directly.
- Dataset retention must be enabled for the destination organization.

If the destination rejects a change for either reason, the migration stops with a message naming it. Other failures are recorded in the end-of-run skip summary, and a rerun repeats them. A locked run with no end time is recorded there too, because it cannot be locked.

## Resumable Migrations

The `nom migrate copy` command supports resumable migrations via the optional `--migration-state-path` flag.

- On each run, a JSON file is written to the specified path recording the old→new RID mappings for every successfully migrated resource.
- If the state file already exists from a previous run, already-migrated resources are automatically skipped, so it is safe to re-run after a failure without duplicating resources.
- Previous state files are automatically versioned (e.g. `migration_state.json` → `migration_state_v2.json`) so no history is lost.

## Failure handling

Transient network failures (connection resets, read timeouts, 429/5xx responses) during video file
transfer are retried automatically with exponential backoff, including status-poll failures after an
upload has already succeeded — so a single dropped request does not abandon a finished upload.

A video file that still cannot be copied is recorded in the end-of-run skip summary
(`N resource(s) were skipped or could not be confirmed`) and the rest of its asset continues
migrating. Whether a rerun re-attempts the file depends on the failure:

- **Copy failed** (network failure that outlasted retries): no mapping is recorded, so a rerun
  re-attempts the file.
- **Unusable at source / ingest failed at destination / ingest timed out / timestamp update
  rejected**: retrying cannot help (or the copy is already recorded), so a rerun does not
  re-attempt it — check the file by hand as the summary line instructs.

Attachment copies retry transient failures the same way. An attachment that still cannot be copied
is recorded in the summary, and its run or asset is migrated without it. A rerun re-attempts the
attachment and adds it to the already-migrated run or asset.

Video files appear in the summary at most once, and attachments at most once for each run or asset
they belong to, with their latest outcome: a rerun that succeeds clears the stale skip entry from the
earlier attempt. Checklist skips are still appended per attempt.

Example — run with an explicit state path:

```sh
nom migrate copy \
  --source-profile SOURCE \
  --destination-profile DEST \
  --config my_migration.yml \
  --migration-state-path ./my_migration_state.json \
  -vv
```

Example — run with parallel top-level migration workers:

```sh
nom migrate copy \
  --source-profile SOURCE \
  --destination-profile DEST \
  --config my_migration.yml \
  --max-workers 4 \
  -vv
```

## Syncing missing channel data (experimental)

> **Warning:** for experimental use only. The behavior and signatures can change without notice.
> There is no `nom migrate` command for this yet; call the Python functions directly, and try them
> on a test dataset first.

`sync_missing_channel_data` backfills the channel **data** an existing destination dataset is missing
relative to a source dataset, over a time window. For every source channel it compares per-bucket data
counts in the source vs. the destination (a channel absent in the destination, or present but empty
over the window, both read as "missing"), exports only the short time-ranges from the source with
server-side export jobs, and streams the points into the destination (auto-creating series as
needed).

It then re-checks until ingestion settles (at most `settle_seconds`) and retries the buckets it could
not stream (`max_retries`). One run streams each channel bucket at most once, because a bucket that
still reads as short can be late, and sending it again would append duplicates. A re-run syncs
whatever is still missing; no state file is kept. Anything that cannot be filled is logged with its
channel, tags, and time-slice, and listed in `report.still_short`. `report.unverified` lists channels
whose points could not be counted on one side, so their completeness is unknown.

> **Notes:** only `DOUBLE`/`INT`/`STRING` channels are synced. Each channel is treated as a single
> series under the optional `tags` filter (extra tag dimensions are not enumerated). Streaming is
> append-only, so a *partially* present bucket is re-streamed in full.

Start with `phase="plan"`, which reports the missing ranges without writing to the destination:

```python
from nominal.core import NominalClient
from nominal.experimental.migration.channel_sync import ChannelSyncOptions, sync_missing_channel_data

source_client = NominalClient.from_profile("SOURCE")
destination_client = NominalClient.from_profile("DEST")

report = sync_missing_channel_data(
    source_client.get_dataset("ri.catalog.main.dataset.<uuid>"),
    source_client,
    destination_client.get_dataset("ri.catalog.main.dataset.<uuid>"),
    start=1_704_067_200_000_000_000,  # 2024-01-01T00:00:00Z, in nanoseconds
    end=1_704_153_600_000_000_000,  # 2024-01-02T00:00:00Z
    options=ChannelSyncOptions(tags={"site": "daq"}, phase="plan"),
)
print(report.planned_ranges)
```
