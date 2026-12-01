/**
 * k9o-databricks-bridge manifest.
 *
 * A data bridge that declares two analytics surfaces for Databricks, bound to a
 * Databricks connection when the bridge is installed. No extension code runs for it:
 * a platform driver runs the bridge, so the manifest has no Console, runtime
 * API or background logic, no state table and no webhook subscription. Egress
 * hosts come from the install binding.
 */

import type { Manifest } from "@k9o/extension-manifest";
import { MANIFEST_VERSION_V2_LAUNCH } from "@k9o/extension-manifest";

export const manifest: Manifest = {
  manifest_version: MANIFEST_VERSION_V2_LAUNCH,
  slug: "databricks-bridge",
  name: "Databricks Bridge",
  version: "1.0.6",
  publisher: {
    name: "Kilimanjaro",
    url: "https://kilimanjaro.dev"
  },
  description:
    "Connects Databricks to K9O datasets: reads from a Databricks table into a dataset, and writes a dataset out to one. The workspace connection comes from the install's binding.",
  permissions: [
    // No documents, collections, attributes or webhooks grants: nothing here calls them, and a webhook subscription needs a declared verification scheme and a handler.
    // The databridge grants name the two surfaces. There is no extension code and no state table; egress hosts come from the install binding.
    { domain: "databridge", action: "write_analytics", qualifier: "*" },
    { domain: "databridge", action: "read_analytics", qualifier: "*" },
  ],
  surfaces: {
    // No extension code: a platform driver runs this bridge. Direction is the surface; the kind is the vendor field.
    console: null,
    runtime_api: null,
    background_logic: null,
    analytics_write: { target: "install-bound", source_vendor: "databricks" },
    analytics_read: { target: "install-bound", sink_vendor: "databricks" },
  },
  attribution: {
    built_by: "kilimanjaro",
    function_category: "data-bridge",
  },
  listing: {
    tagline: "Connect K9O to Databricks",
    long_description:
      "**Databricks connector for K9O.** Reads from a Databricks table into a K9O dataset, and writes a K9O dataset out to a Databricks table. The workspace connection is set when the connector is bound to a project.",
    categories_secondary: ["data-bridge", "databricks-bridge"],
    keywords: ["databricks-bridge", "data-bridge", "databricks"],
  } as Manifest["listing"] & {
    readonly appIconUrl?: string;
    readonly bannerUrl?: string;
    readonly previewUrls?: readonly string[];
  },
};
