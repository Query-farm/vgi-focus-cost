<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Normalize AWS, Azure and Google Cloud Billing Exports to FinOps FOCUS in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-focus-cost/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-focus-cost/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-focus-cost/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-focus-cost?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/focus-cost/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-focus-cost</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Every cloud bills in its own dialect: AWS writes `line_item_unblended_cost`, Azure writes
`CostInBillingCurrency`, GCP writes a nested `cost` plus a `credits` array. The FinOps Foundation's
[FOCUS](https://focus.finops.org) specification (FinOps Open Cost and Usage Specification) defines one
schema for all of them. This worker reads the billing **export files you already have** and returns
FOCUS rows, so one SQL query covers every cloud.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/focus-cost/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'focus' AS focus (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-focus-cost@v0.2.0 vgi-focus-worker'
);

-- July invoice cost by team tag in the AWS CUR 2.0 sample
SELECT Tags['team'] AS team, sum(BilledCost) AS billed
FROM focus.main.focus('sample://aws_cur2', billing_period := '2026-07')
WHERE Tags['team'] IS NOT NULL
GROUP BY team
ORDER BY billed DESC;

-- Checks a native FOCUS 1.2 export does not pass as FOCUS 1.3
SELECT check_name, column_name, status
FROM focus.main.focus_validate('sample://focus12', spec_version := '1.3')
WHERE status <> 'pass'
ORDER BY check_name, column_name;

-- Error-level checks of the mapped GCP billing export sample
SELECT check_name, column_name, failing_rows, sample_value
FROM focus.main.focus_validate(
  'sample://gcp/gcp_billing_export_v1_01A2B3_202607.parquet'
)
WHERE severity = 'error'
ORDER BY failing_rows DESC, check_name;
```

## Documentation

- **[Orchard: Normalize AWS, Azure and Google Cloud Billing Exports to FinOps FOCUS](https://query.farm/products/orchard/connectors/focus-cost/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/focus-cost/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make build                    # uv sync
make test-unit                # pytest: mapping goldens, decimal reference, projection proof, units
make test-sql TRANSPORT=stdio # test/sql/*.test through Haybarn 2.0 (also launch, http)
make lint-explain             # vgi-lint metadata gate (fail_on = info)
make check                    # everything CI runs
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
