# Databricks Bridge API reference

For operators. The extension is a manifest only. It exposes two analytics surfaces and the grants for them. It has no function, route, table, schedule, event or error of its own.

## Contents

1. [Surfaces](#surfaces)
2. [Grants](#grants)
3. [Settings](#settings)
4. [Other surfaces](#other-surfaces)

## Surfaces

| Surface | Target | Vendor field | Meaning |
|---|---|---|---|
| `analytics_read` | `install-bound` | sink vendor `databricks` | Read from a Databricks table into a dataset. |
| `analytics_write` | `install-bound` | source vendor `databricks` | Write a dataset out to a Databricks table. |

`install-bound` means the operator binding supplies the target.

## Grants

| Domain | Action | Qualifier | Meaning |
|---|---|---|---|
| `databridge` | `read_analytics` | `*` | Declares the `analytics_read` surface: read from a Databricks table into a dataset. |
| `databridge` | `write_analytics` | `*` | Declares the `analytics_write` surface: write a dataset out to a Databricks table. |

## Settings

The extension declares no install settings and no feature flags. Everything about the connection is part of the binding.

## Other surfaces

`console`, `runtime_api` and `background_logic` are `null`. The extension declares no storage surface, no webhook permission and no webhook route.
