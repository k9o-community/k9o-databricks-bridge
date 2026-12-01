# Databricks Bridge

Databricks Bridge (slug `databricks-bridge`) connects Databricks to datasets: one surface reads from a Databricks table into a dataset, and the other writes a dataset out to it. The connection comes from the binding that an operator sets when the bridge is installed in a project, and a platform driver runs the connection. The extension is a manifest only and carries no code of its own.

## Contents

1. [Quick start](#1-quick-start)
2. [What it does and does not do](#2-what-it-does-and-does-not-do)
3. [Requirements](#3-requirements)
4. [Install and configure](#4-install-and-configure)
5. [Troubleshooting](#5-troubleshooting)
6. [What it stores and where it sends data](#6-what-it-stores-and-where-it-sends-data)
7. [Limits](#7-limits)
8. [Placeholders](#8-placeholders)
9. [Where to go next](#9-where-to-go-next)

## 1. Quick start

1. Install the extension in `<project-slug>` from the catalogue ([Install and configure](#4-install-and-configure)).
2. Have an operator create the binding that carries the connection details for Databricks ([Requirements](#3-requirements)).
3. Bind the `analytics_read` surface, the `analytics_write` surface, or both, to the dataset `<dataset-slug>`.

Once the bridge is bound, a dataset the binding feeds or reads is queried with SQL through the SDK (`@k9o/core`, `K9O_API_KEY` in the environment):

`snippets/illustrative/query-the-dataset.ts`

Illustrative: shows the shape of the call. Replace the placeholders for your project.

```ts
import { createClient, KError } from "@k9o/core";

const k9o = createClient({
  orgSlug: "<org-slug>",
  projectSlug: "<project-slug>",
  apiKey: process.env.K9O_API_KEY,
});

try {
  const { data, meta } = await k9o.query("SELECT * FROM dataset.<dataset-slug> LIMIT 10");
  console.log(data, meta.truncated);
} catch (e) {
  if (e instanceof KError) console.error(e.code, e.message);
  else throw e;
}
```

`query` returns `{ data, meta }`: `data` is the array of rows and `meta.truncated` is `true` when the row cap cut the result short. A failure throws `KError`, and the catch block prints its `code` and `message`.

The [usage guide](usage-guide.md) walks through the tasks. The `<org-slug>`, `<project-slug>` and `<dataset-slug>` placeholders are listed in [section 8](#8-placeholders).

## 2. What it does and does not do

**It does**

- Declare the `analytics_read` surface (sink vendor `databricks`) and the `analytics_write` surface (source vendor `databricks`). Both targets are `install-bound`: the operator binding supplies them.
- Request three grants or fewer, and nothing else: `databridge` `read_analytics` and `write_analytics`.
- Leave the connection to the platform driver and the operator binding.

**It does not**

- Contain or run any code. It has no Console page, no runtime API, no background logic, no function, no tables and no migrations.
- Hold, receive or declare a credential. The binding carries the connection details.
- Ask for document, collection, table, attribute or webhook access.
- Declare an install setting.

## 3. Requirements

| Need | Detail |
|---|---|
| Databricks workspace | A host ending in `cloud.databricks.com`, `azuredatabricks.net` or `gcp.databricks.com`. |
| SQL warehouse | An HTTP path of the form `/sql/<version>/warehouses/<id>`. |
| Unity Catalog | A catalog name; tables are addressed as `catalog.schema.table`, all lowercase. |
| Change data | Delta Lake change data feed enabled on each source table (`delta.enableChangeDataFeed=true`). |
| Authentication | `pat` (personal access token, the default), `oauth_m2m` (service-principal client credentials) or `azure_ad`. |

Platform: a project in which an operator can install an extension and create a binding.

## 4. Install and configure

Install the extension in the project from the catalogue, then have an operator set the binding. The extension declares no install settings. Everything about the connection is part of the binding.

| Setting | Type | Default | Range | Effect |
|---|---|---|---|---|
| None | | | | The manifest declares no install settings. |

## 5. Troubleshooting

| You see | Cause | Fix |
|---|---|---|
| No data moves in either direction | No binding names this extension, or the binding is not confined to the dataset. | Create or correct the binding for `<dataset-slug>`. |
| The connection is refused | The binding names the wrong host, or the host is not reachable from the platform driver. | Correct the binding. |
| Authentication fails | The binding holds missing, expired or wrong credentials. | Enter the credentials again in the binding. |
| No change rows arrive from a source table | Delta Lake change data feed is off on the table. | Set `delta.enableChangeDataFeed=true` on the table. |

## 6. What it stores and where it sends data

The extension stores nothing and creates no table. It holds no credential and carries no pricing.

What leaves the platform is decided by the platform driver and the operator binding. The extension declares no `egress` grant. Egress hosts come from the install binding. The extension names no host. The `analytics_write` surface sends the rows of a dataset to a Databricks table; the `analytics_read` surface reads from a Databricks table into a dataset.

## 7. Limits

The extension sets no rate limit, payload cap, page size or timeout. Limits that apply to a transfer come from the platform driver and from Databricks.

## 8. Placeholders

| Placeholder | Stands for | Where to find it |
|---|---|---|
| `<project-slug>` | The slug of the project that installs the extension. | The project settings. |
| `<dataset-slug>` | The dataset that the surface reads into or writes from. | The dataset list of the project. |
| `<org-slug>` | Your organization slug. | The Console, in the organization settings. |

## 9. Where to go next

- [Usage guide](usage-guide.md): install the bridge, follow the data, change a setting, stop it.
- [API reference](api-reference.md): surfaces, grants and settings.
