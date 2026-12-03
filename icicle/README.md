# icicle

`icicle` moves protobuf files from S3 into Iceberg tables. It is built on
[glacon](https://github.com/helium/glacon), the route runtime that also runs
the standalone icicle service for RADIUS and CDRs.

The service runs one or more **routes**, one per data type. Every route has
the same three stages:

```mermaid
flowchart LR
    s3[(S3 bucket)] --> input

    subgraph icicle["icicle server · one route per data type"]
        direction LR
        input["Input<br/>poll + read"]
        mw["Middleware<br/>accept + convert, or reject"]
        out["Output<br/>spool → batched commit"]
        input --> mw --> out
    end

    out --> table[(Iceberg table)]
```

| Stage | What it does |
|---|---|
| Input | Polls one bucket for a file prefix and decodes each protobuf message into a record, or drops it. A drop is counted in `glacon_decode_failures_total`. |
| Middleware | Makes any decision that is not decoding: for each record, either the record the output writes or why it was rejected. One result per record, in order. A route with no such decision uses the library's `Passthrough`, as `usage_stats` and `enabled_carriers` do. |
| Output | Turns records into rows of one Iceberg table, spools them to disk and commits them in batches. It creates the table on first start. |

glacon handles polling, batching, the ledger of processed files, replay after
a crash, and supervision. A route only provides its decoding, its middleware
and its table.

## Data

Each route has its own section here, its own module under `src/data/` and its
own section in the settings.

| Route | Source files | Table |
|---|---|---|
| [`mobile_hotspot_history`](#mobile_hotspot_history) | `mobile_hotspot_change_report` | `chain.mobile_hotspot_history` |
| [`usage_stats`](#usage_stats) | `radio_usage_stats_ingest_report_v2` | `hotspots.usage_stats` |
| [`enabled_carriers`](#enabled_carriers) | `enabled_carriers_report` | `hotspots.enabled_carriers_history` |

Every section is optional: a process runs the routes its settings name, and
refuses to start if they name none. `usage_stats` and `enabled_carriers` are
ports of `glacon-rs` data types of the same shape, so their tables are the
ones `glacon-rs` writes and they make exactly the decisions it made. Both have
a `Passthrough` middleware: turning one of their reports into a row is
decoding work, so it all happens in the input, and a message that cannot be
decoded is dropped there and counted in `glacon_decode_failures_total`.

### `mobile_hotspot_history`

This route turns each `mobile_hotspot_change_report` written by the ingest
service into one row of `chain.mobile_hotspot_history`. In production the
table lives in the Iceberg catalog behind Trino's `mobile` catalog, so its
full name is `mobile.chain.mobile_hotspot_history`.

The rows are the ones `network.chain.mobile_hotspot_history` holds, plus two
columns: `asserted_lat` and `asserted_lon`, the center of the asserted H3
cell. Trino has no H3 functions, so dbt models can only measure distances
from an assertion if the center is already in the table.

```mermaid
flowchart LR
    s3[("ingest chain bucket<br/>mobile_hotspot_change_report.*.gz")] --> input

    subgraph route["route mobile_hotspot_history"]
        direction LR
        input["MobileHotspotChangeInput<br/>report as read<br/>+ file_ts, record_index"]
        mw["MobileHotspotHistoryMiddleware<br/>validate → convert → locate<br/>+ asserted_lat<br/>+ asserted_lon"]
        out["MobileHotspotHistoryTable<br/>one row per accepted report"]
        input -->|MobileHotspotChangeReport| mw
        mw -->|MobileHotspotHistory| out
    end

    mw -.->|"Rejected (reason)"| metric(["glacon_middleware_errors_total"])
    out --> table[("chain.mobile_hotspot_history")]
```

The code is in `src/data/mobile_hotspot_history/`:

| Stage | Code | What it does |
|---|---|---|
| Input | [`input.rs`](src/data/mobile_hotspot_history/input.rs) | Makes no decisions. It hands each `MobileHotspotChangeReportV1` on untouched, with its `file_ts` and `record_index`. |
| Middleware | [`middleware.rs`](src/data/mobile_hotspot_history/middleware.rs) | Makes every decision: rejects, converts and locates (see below). |
| Output | [`output.rs`](src/data/mobile_hotspot_history/output.rs) | Writes one row per accepted report. It writes nothing for a rejected one. |

#### What the middleware does

`MobileHotspotHistoryMiddleware` returns one result per report, in order. It
holds no state, so a batch replayed after a crash gives the same results. Each
report goes through three steps:

1. **Validate.** A report is rejected if it has no report, change, metadata,
   `pub_key` or `asset`, or if a timestamp is out of range. glacon counts each
   rejection in `glacon_middleware_errors_total` and logs it. The reasons are
   `missing_report`, `missing_change`, `missing_metadata`, `missing_pub_key`,
   `missing_asset` and `invalid_timestamp`.
2. **Convert.** Each field becomes what the network table holds, the same way
   `glacon-rs` did it:
   - Timestamps become `timestamptz`.
   - `pub_key` becomes the Helium key string.
   - `animal_name` is derived from `pub_key`.
   - `asset` becomes bs58.
   - `device_type` becomes `CBRS`, `WIFI_INDOOR`, `WIFI_OUTDOOR`,
     `WIFI_DATA_ONLY` or `UNKNOWN`.
   - Empty `serial_number` and `asserted_hex` become NULL.
3. **Locate.** This is the one place H3 math happens.
   - `asserted_hex` is parsed, with or without a `0x` prefix, as an H3
     `CellIndex`.
   - The cell's center, from `h3o`, fills two columns: `asserted_lat` (its
     latitude) and `asserted_lon` (its longitude), both in degrees.
   - Both columns are left empty when there is no usable cell: either the
     hotspot is unasserted, or `asserted_hex` is not a valid H3 cell (which
     also logs a warning). The row is still written either way, since the
     network table keeps it too.

#### Table

The table is an event log: one row per chain update, not one row per hotspot.
It is partitioned by `day(timestamp)` and sorted by `pub_key`, then
`timestamp`.

| Column | Type | Meaning |
|---|---|---|
| `file_ts` | bigint | Time in the source file's name, in epoch milliseconds |
| `record_index` | bigint | Position of the report within its file |
| `received_timestamp` | timestamptz | When ingest received the change |
| `block` | bigint | Solana block of the change |
| `timestamp` | timestamptz | When the change took effect on chain |
| `pub_key` | varchar | Hotspot key |
| `animal_name` | varchar | Three-word name derived from `pub_key` |
| `asset` | varchar | Hotspot NFT, in bs58 |
| `serial_number` | varchar | Empty when not set |
| `device_type` | varchar | `CBRS`, `WIFI_INDOOR`, `WIFI_OUTDOOR`, `WIFI_DATA_ONLY` or `UNKNOWN` |
| `asserted_hex` | varchar | Asserted H3 cell. Empty when the hotspot is unasserted |
| `asserted_lat` | double | **New.** Latitude of the cell's center. Empty when there is no valid cell |
| `asserted_lon` | double | **New.** Longitude of the cell's center. Empty when there is no valid cell |
| `azimuth` | integer | Antenna azimuth |
| `signer` | varchar | Key that signed the change |

#### Settings

Settings for this route go under `[mobile_hotspot_history]`. It has one input,
named `chain`, and that name is the ledger's key, so don't rename it.
`start_after = "1970-01-01T00:00:00Z"` makes the first run read the whole
bucket.

### `usage_stats`

This route turns each `radio_usage_stats_ingest_report_v2` written by the
mobile ingest service into one row of `hotspots.usage_stats` — in production
`mobile.hotspots.usage_stats`. It is a port of `glacon-rs`'s
`radio_usage_stats` data type.

**This table is live.** The Railway service `glacon-usage-stats`
(`mobile-oracles`, `mainnet`) runs that data type today with
`GLACON_RS__SINK__NAMESPACE: "hotspots"` and
`GLACON_RS__SINK__TABLE_NAME: "usage_stats"`, so pointing this route at it is a
cutover from a running writer, exactly like `enabled_carriers` -- not a first
run into an empty table. The table has snapshots, so a first start with an
empty ledger hits `fresh_state`; see the cutover note in
`pkg/settings-template.toml`.

Every record that decodes is written: `glacon-rs` implements neither
`should_ingest` nor `dedup_column` for this type, so nothing is filtered or
deduplicated and the middleware is `Passthrough`.

#### What the input does

`UsageStatsInput::decode` turns one message into one row, or drops it. A
dropped message is counted in `glacon_decode_failures_total`, which glacon
logs with the file it came from; the input's own warn adds which message and
why.

1. **Drop what cannot be a row.** A message carrying no report, or any of
   `received_timestamp_ms`, `epoch_start_timestamp_ms`,
   `epoch_end_timestamp_ms` or `timestamp_ms` out of range. Every timestamp on
   this wire format is in **milliseconds**.
2. **Convert the rest.** `hotspot_pubkey` becomes its base58 string, and each
   `carrier_id` becomes its name with the proto's `carrier_id_v2_` prefix
   stripped — `unknown` for a carrier this build does not know, so a newer
   proto never fails a file.

#### Table

One row per report, partitioned by `day(epoch_start_timestamp)` and sorted by
`hotspot_pubkey`, then `epoch_start_timestamp`. A query that bounds only
`file_ts` scans every partition.

| Column | Type | Meaning |
|---|---|---|
| `file_ts` | bigint | Time in the source file's name, in epoch milliseconds |
| `record_index` | bigint | Position of the report within its file |
| `received_timestamp` | timestamptz | When ingest received the report |
| `hotspot_pubkey` | varchar | Hotspot key |
| `epoch_start_timestamp` | timestamptz | Start of the usage epoch; the partition key |
| `epoch_end_timestamp` | timestamptz | End of the usage epoch |
| `timestamp` | timestamptz | Clock supplied by the reporting radio |
| `user_count_total` | bigint | Users served over the epoch |
| `rewarded_bytes_transferred_total` | bigint | |
| `unrewarded_bytes_transferred_total` | bigint | |
| `sampling_user_count_total` | bigint | Demand-sampling users |
| `sampling_bytes_transferred_total` | bigint | Demand-sampling bytes, distinct from the two above |
| `carrier_transfer_info` | array(row) | Per-carrier `carrier_id`, `user_count`, rewarded and unrewarded bytes |
| `sampling_carrier_transfer_info` | array(row) | Per-carrier `carrier_id`, `user_count`, `bytes_transferred` |

The two breakdowns stay nested lists; nothing explodes them into rows.

### `enabled_carriers`

This route turns each `enabled_carriers_report` written by the mobile ingest
service into one row of `hotspots.enabled_carriers_history` — in production
`mobile.hotspots.enabled_carriers_history`.

**This table is live.** `glacon-rs-enabled-carriers-info` writes it today, and
glacon's `create_table_if_not_exists` does not migrate an existing schema, so
`output.rs` must keep matching the production DDL that
`dbt/scripts/external_sources.sql` mirrors. Note the namespace: `hotspots`.
`glacon-rs`'s own source defaults it to `mobile` and its deployment overrides
that, so writing `mobile` here would quietly create a second table.

#### What the input does

`EnabledCarriersInput::decode` turns one message into one row, or drops it. A
dropped message is counted in `glacon_decode_failures_total`, which glacon
logs with the file it came from; the input's own warn adds which message and
why. The middleware is `Passthrough`: nothing is filtered or deduplicated
after decoding.

1. **Drop what cannot be a row.** A message carrying no report, or with
   `received_timestamp_ms` or `timestamp_ms` out of range. Both are in
   **milliseconds**.
2. **Convert the rest.** `hotspot_pubkey` and `signer` become their base58
   strings, each carrier id becomes its name (`unknown` when unrecognized),
   and an empty `firmware_version` becomes NULL. An empty carrier list stays
   an empty list: the column distinguishes it from an absent one.

#### Table

A history table: one row per report, not one row per hotspot, so the current
set of carriers is the latest row per `hotspot_pubkey` and picking it is the
consumer's job. Partitioned by `day(received_timestamp)` and sorted by
`hotspot_pubkey`, then `received_timestamp`.

| Column | Type | Meaning |
|---|---|---|
| `file_ts` | bigint | Time in the source file's name, in epoch milliseconds |
| `record_index` | bigint | Position of the report within its file |
| `received_timestamp` | timestamptz | When ingest received the report; the partition key |
| `hotspot_pubkey` | varchar | Hotspot key |
| `enabled_carriers` | array(varchar) | Carriers enabled for offload |
| `sampling_enabled_carriers` | array(varchar) | Carriers in a demand-sampling window |
| `firmware_version` | varchar | NULL when the report carried none |
| `timestamp` | timestamptz | Clock supplied by the reporting device |
| `signer` | varchar | Key that signed the report |

## Adding a data type

1. Add a module `src/data/<route>/` with four pieces, using
   `mobile_hotspot_history` as the template:
   - an input (a `GlaconInput`) that only reads;
   - a middleware (a `GlaconCoreMiddleware`) that makes every decision,
     rejecting with a `GlaconRecordError` reason;
   - an output (a `GlaconOutput`);
   - a `route()` that wires them together.
2. Add a `<route>` section to `Settings` in `src/settings.rs`, and add its
   route in `src/cli/server.rs`.
3. Add its section to `pkg/settings-template.toml`.
4. Add a section for it under [Data](#data) in this README.

## Delivery

Delivery is at-least-once for every route. If the process crashes after an
Iceberg commit but before the spool file is removed, that batch is committed
again. `(file_ts, record_index)` identifies a source message, so deduplicate
on it before relying on row order, for example before a `lead()` over a
hotspot's history.

## Running

```sh
icicle -c settings.toml server
```

- **Settings.** `pkg/settings-template.toml` documents every key. Any key can
  also come from the environment: uppercase, prefixed with `ICICLE`, with
  `__` between levels. For example,
  `ICICLE__MOBILE_HOTSPOT_HISTORY__INPUTS__CHAIN__BUCKET__BUCKET=...`.
- **Which routes run.** Every route's section is optional, and a process runs
  the ones its settings name. A configuration naming none is refused with
  `no data types configured` rather than left to idle.
- **Durable volumes.** Each route's `route.state_dir` (the ledger) and
  `output.spool_dir` (rows not yet committed) must be on a durable volume.
  Each route needs its **own** `state_dir`, and startup refuses a
  configuration where two share one: the ledger is a single `state.db` per
  directory whose rows are keyed by input name, not by route, so two routes
  sharing it resume from each other's files and silently skip their own.
  `spool_dir` may be shared -- each output spools to
  `<spool_dir>/<route>/<output>`.
  If a route's ledger is lost while its table holds data, startup refuses,
  unless that route sets `fresh_state = "proceed"`.
- **Metrics.** They are served on `metrics.endpoint` (default `0.0.0.0:19000`)
  and are all glacon's `glacon_*` series, labelled with `route`.

## Tests

Most of the logic is in whichever stage makes each route's decisions, so most
of the tests are there too:

- **Decision unit tests.** For `mobile_hotspot_history` they are in
  `middleware.rs`: one test per `Rejected` reason, the field conversions, the
  H3 center, and the one-result-per-record contract. For `usage_stats` and
  `enabled_carriers`, whose decisions are all decoding, they are in
  `input.rs`: one test per reason a message is dropped, plus the field
  conversions.
- **Other unit tests.** The settings validation, the shipped template, and
  the pinned route and input names.
- **One end-to-end test per route.** A file goes in a bucket, the real route
  runs, and the rows are read back from Trino. It checks that rejected
  reports are not written and that the values survive the trip through
  Arrow, Parquet and Iceberg.

```sh
cargo test -p icicle --lib
```

The integration tests need the services in the workspace `docker-compose.yml`
(RustFS, Polaris and Trino):

```sh
docker compose up -d --wait
cargo test -p icicle --test integrations
```
