# Altertable

This page guides you through the process of setting up the [Altertable](https://altertable.ai) destination connector.

## Prerequisites

1. An [Altertable](https://altertable.ai) account.
2. Your lakehouse credentials (username and password) — see the [Altertable documentation](https://altertable.ai/docs/analytical-database/authentication) to retrieve them.
3. An existing catalog — see the [Altertable documentation](https://altertable.ai/docs/analytical-database/altertable-catalogs) to create one.

## Connection parameters

- **Username**
  - Your Altertable lakehouse username.
- **Password**
  - Your Altertable lakehouse password.
- **Catalog**
  - The target catalog where data will be written.
- **Schema**
  - The default schema within the catalog to write data to. Streams with a namespace are written to the schema named after it.
- **Host** _(optional)_
  - Hostname of the Altertable Flight SQL server. Defaults to `flight.altertable.ai`.
- **Port** _(optional)_
  - Port of the Altertable Flight SQL server. Defaults to `443`.
- **Use TLS** _(optional)_
  - Whether to use TLS for the connection. Defaults to `true`. Recommended for production.
- **Flush Threshold (MB)** _(optional)_
  - Size of buffered records (in Arrow format) above which they are written to Altertable, without waiting for the next checkpoint. Peak memory is roughly 2x this value. Defaults to 1/5th of the container memory limit, or 100MB if there is no limit.

## Supported sync modes

| Sync mode                                                                                                                                     | Supported? |
| :-------------------------------------------------------------------------------------------------------------------------------------------- | :--------- |
| [Full Refresh - Overwrite](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/full-refresh-overwrite)                   | Yes        |
| [Full Refresh - Append](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/full-refresh-append)                         | Yes        |
| [Full Refresh - Overwrite + Deduped](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/full-refresh-overwrite-deduped) | No         |
| [Incremental Sync - Append](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/incremental-append)                      | Yes        |
| [Incremental Sync - Append + Deduped](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/incremental-append-deduped)    | Yes        |

## Output schema

Each stream is written to its own table within the configured catalog, in the schema matching its namespace (see [Namespace support](#namespace-support)). Columns are mapped from the source JSON schema to DuckDB types.

Each table also has the [Airbyte metadata columns](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-metadata-fields), after the stream columns:

| Column                   | Type          | Description                                                                                       |
| :----------------------- | :------------ | :------------------------------------------------------------------------------------------------ |
| `_airbyte_raw_id`        | `VARCHAR`     | A UUID assigned to each record.                                                                   |
| `_airbyte_extracted_at`  | `TIMESTAMPTZ` | When the source extracted the record.                                                             |
| `_airbyte_meta`          | `JSON`        | The `sync_id` of the sync that wrote the record, and the `changes` the source made to its fields. |
| `_airbyte_generation_id` | `BIGINT`      | The generation of the stream when the record was written.                                         |

With Incremental - Append + Deduped, a record replacing an existing one also replaces its metadata, so `_airbyte_extracted_at` is the time the latest version of the record was extracted.

Tables written by a version of this destination older than 0.2.0 get these columns on their next sync. Their previous rows have `NULL` metadata.

## Data type map

Airbyte JSON Schema types are mapped to Altertable (DuckDB) types as follows:

| Airbyte Type                                                                | Altertable Type |
| :-------------------------------------------------------------------------- | :-------------- |
| `string`                                                                    | `VARCHAR`       |
| `string` + `format: date`                                                   | `DATE`          |
| `string` + `format: date-time`                                              | `TIMESTAMPTZ`   |
| `string` + `format: date-time` + `airbyte_type: timestamp_without_timezone` | `TIMESTAMP`     |
| `string` + `format: time`                                                   | `TIME`          |
| `integer`                                                                   | `BIGINT`        |
| `number` + `airbyte_type: integer`                                          | `BIGINT`        |
| `number`                                                                    | `DOUBLE`        |
| `boolean`                                                                   | `BOOLEAN`       |
| `object` / `array` / any other type                                         | `VARCHAR`       |

Objects and arrays are stored as JSON-encoded strings.

A `number` column is created as `BIGINT` instead of `DOUBLE` when the first records written to it are all integers and some are beyond ±2^53, which `DOUBLE` can't represent exactly (e.g. IDs). Existing columns keep their type: refresh the stream to recreate them. The sync fails when later records can't be written exactly with the column type, rather than rounding them.

## Namespace support

This destination supports [namespaces](https://docs.airbyte.com/platform/using-airbyte/core-concepts/namespaces). The namespace maps to an Altertable schema within the configured catalog, which is created if it does not exist. Streams without a namespace (e.g. when the connection uses the "Destination default" namespace) are written to the configured schema.

## Refreshes and clears

This destination supports [refreshes](https://docs.airbyte.com/platform/operator-guides/refreshes) and [clears](https://docs.airbyte.com/platform/operator-guides/clear):

- **Refresh and retain records** appends the reloaded records to the existing table.
- **Refresh and remove records** replaces the table when the first batch of reloaded records is written, so previous records are no longer available while the rest of the refresh runs.
- **Clear** empties the table once the sync completes.

Records are tagged with their generation in the `_airbyte_generation_id` column, but refreshes replace the table instead of deleting the records of previous generations.

## Changelog

<details>
  <summary>Expand to review</summary>

| Version | Date       | Pull Request | Subject         |
| :------ | :--------- | :----------- | :-------------- |
| 0.2.1   | 2026-11-30 | [29](https://github.com/altertable-ai/airbyte-destination-altertable/pull/29) | Convert records to Arrow faster |
| 0.2.0   | 2026-11-25 | [27](https://github.com/altertable-ai/airbyte-destination-altertable/pull/27) | Write the Airbyte metadata columns (`_airbyte_raw_id`, `_airbyte_extracted_at`, `_airbyte_meta`, `_airbyte_generation_id`) |
| 0.1.6   | 2026-11-24 | [17](https://github.com/altertable-ai/airbyte-destination-altertable/pull/17) | Flush buffered records before the next checkpoint once they reach a size limit |
| 0.1.5   | 2026-11-24 | [22](https://github.com/altertable-ai/airbyte-destination-altertable/pull/22) | Keep large integers exact in `number` columns |
| 0.1.4   | 2026-11-24 | [21](https://github.com/altertable-ai/airbyte-destination-altertable/pull/21) | Reopen the Flight session when it expires during a sync |
| 0.1.3   | 2026-11-23 | [20](https://github.com/altertable-ai/airbyte-destination-altertable/pull/20) | Support refreshes and clears |
| 0.1.2   | 2026-11-23 | [19](https://github.com/altertable-ai/airbyte-destination-altertable/pull/19) | Write streams to the schema matching their namespace |
| 0.1.1   | 2026-11-23 | [18](https://github.com/altertable-ai/airbyte-destination-altertable/pull/18) | Bump altertable-flightsql to 0.4.1 to fix session options encoding |
| 0.1.0   | 2026-04-08 |              | Initial release |

</details>
