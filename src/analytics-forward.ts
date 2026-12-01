/**
 * k9o-databricks-bridge — analytics-forward path.
 *
 * Distinct from writer.ts's write-back direction: this takes the same
 * normalised CDC events cdc.ts already produces (Databricks -> K9O) and forwards
 * them into an analytics dataset with k9o.analytics.write(), instead of or in
 * addition to a K9O table. This module turns a CDC event into an analytics
 * row; the platform checks the rows against the target dataset's schema.
 *
 * A delete's `document` is whatever cdc.ts reconstructed from the Delta change feed before-image (in
 * practice just the primary-key columns). The `?? primaryKeyValues` fallback
 * only applies to an event with neither; either way _op="d" lets the dataset
 * represent a tombstone if its schema declares one. Nothing is invented here.
 */

import { createExtensionClient, type ExtensionClient } from "@k9o/extension-runtime";
import type { NormalisedDatabricksCdcEvent } from "./cdc.ts";

export type AnalyticsForwardResult = {
  ingested: number;
  skipped: number;
  skippedDetails: ReadonlyArray<{ index: number; reason: string }>;
};

export function eventToAnalyticsRow(event: NormalisedDatabricksCdcEvent): Record<string, unknown> {
  return {
    ...(event.document ?? event.primaryKeyValues),
    _op: event.op,
    _table_fqn: event.tableFqn,
    _commit_ts_ms: event.commitTsMs,
    _commit_version: event.commitVersion,
  };
}

/**
 * forwardToAnalytics — send a batch of already-normalised CDC events to the
 * named Pulse Analytics Dataset. `datasetSlug` must match a
 * `databridge`/`write_analytics` manifest grant for this bridge's install.
 * No-ops (returns zeros) on an empty batch rather than making a pointless call.
 */
export async function forwardToAnalytics(
  datasetSlug: string,
  events: readonly NormalisedDatabricksCdcEvent[],
  onError: "skip" | "reject" = "skip",
  k9o: Pick<ExtensionClient, "analytics"> = createExtensionClient(),
): Promise<AnalyticsForwardResult> {
  if (events.length === 0) return { ingested: 0, skipped: 0, skippedDetails: [] };
  const rows = events.map(eventToAnalyticsRow);
  const res = await k9o.analytics.write(datasetSlug, rows, { onError });
  return { ingested: res.ingested, skipped: res.skipped, skippedDetails: res.skippedDetails };
}
