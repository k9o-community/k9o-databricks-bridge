/**
 * k9o-databricks-bridge — Delta Lake CHANGE_DATA_FEED envelope normalisation.
 *
 * CDC source: `SELECT * FROM table_changes('catalog.schema.table', fromVersion)`
 * returns rows + `_change_type` ('insert' / 'update_preimage' / 'update_postimage' /
 * 'delete') + `_commit_version` (Delta table version; numeric monotone) +
 * `_commit_timestamp`.
 *
 * Update pairing: `update_preimage` + `update_postimage` rows share commit_version;
 * bridge pairs by (commit_version, PK) match.
 *
 * Position cursor: `_commit_version` (long; monotone within Delta table).
 */

import {
  type Position, parseNumericPosition, type CdcOp, deepEqual,
} from "./shared/index.ts";
import { databricksRowToStackDocument, type TableMapping } from "./schema-mapper.ts";

export type DatabricksCdcSource = {
  /** Delta commit version (monotone within table; string-encoded long) */
  commitVersion: string;
  /** Commit timestamp ms (from _commit_timestamp) */
  tsMs: number;
  /** Catalog name */
  catalog: string;
  /** Fully-qualified "catalog.schema.table" */
  table: string;
};

export type DatabricksCdcEnvelope = {
  op: CdcOp;
  source: DatabricksCdcSource;
  before: Record<string, string | null> | null;
  after: Record<string, string | null> | null;
  receivedAtMs: number;
};

export type NormalisedDatabricksCdcEvent = {
  op: CdcOp;
  tableFqn: string;
  commitVersion: string;
  commitTsMs: number;
  document: Record<string, unknown> | null;
  primaryKeyValues: Record<string, unknown>;
  receivedAtMs: number;
};

export function classifyChangeType(changeType: string): CdcOp {
  switch (changeType.toLowerCase()) {
    case "insert": return "c";
    case "update_postimage": return "u";
    case "delete": return "d";
    case "update_preimage": return "unknown";  // paired internally
    default: return "unknown";
  }
}

/**
 * pairUpdateRows — fold (update_preimage + update_postimage) rows by commitVersion+PK.
 */
export function pairUpdateRows(
  rawRows: readonly { changeType: string; commitVersion: string; pkKey: string; row: Record<string, string | null> }[],
): { commitVersion: string; pkKey: string; before: Record<string, string | null> | null; after: Record<string, string | null> | null }[] {
  const grouped = new Map<string, { commitVersion: string; pkKey: string; before: Record<string, string | null> | null; after: Record<string, string | null> | null }>();
  for (const r of rawRows) {
    if (r.changeType !== "update_preimage" && r.changeType !== "update_postimage") continue;
    const key = `${r.commitVersion}|${r.pkKey}`;
    const entry = grouped.get(key) ?? { commitVersion: r.commitVersion, pkKey: r.pkKey, before: null, after: null };
    if (r.changeType === "update_preimage") entry.before = r.row;
    if (r.changeType === "update_postimage") entry.after = r.row;
    grouped.set(key, entry);
  }
  return Array.from(grouped.values());
}

export function extractDatabricksPosition(env: DatabricksCdcEnvelope): Position {
  return parseNumericPosition(env.source.commitVersion, "databricks-commit-version");
}

/**
 * extractDatabricksTxId — the Delta commit version is the transaction: every
 * row written by one commit shares it. Used to count transactions per tick.
 */
export function extractDatabricksTxId(env: DatabricksCdcEnvelope): string {
  return env.source.commitVersion;
}

export function normaliseDatabricksEnvelope(
  env: DatabricksCdcEnvelope, mappings: ReadonlyMap<string, TableMapping>,
): NormalisedDatabricksCdcEvent | null {
  const mapping = mappings.get(env.source.table);
  if (!mapping) return null;
  const rowSource = env.op === "d" ? env.before : env.after;
  const document = rowSource ? databricksRowToStackDocument(rowSource, mapping) : null;
  const primaryKeyValues: Record<string, unknown> = {};
  if (rowSource) {
    for (const pkCol of mapping.primaryKey) {
      const colMap = mapping.columns.find(c => c.vendorColumn === pkCol);
      if (colMap && pkCol in rowSource) {
        primaryKeyValues[colMap.k9oField] = document?.[colMap.k9oField] ?? null;
      }
    }
  }
  return {
    op: env.op, tableFqn: env.source.table,
    commitVersion: env.source.commitVersion, commitTsMs: env.source.tsMs,
    document, primaryKeyValues, receivedAtMs: env.receivedAtMs,
  };
}

export function extractBeforeAfterDelta(env: DatabricksCdcEnvelope, mapping: TableMapping): Record<string, { before: unknown; after: unknown }> {
  if (env.op !== "u" || !env.before || !env.after) return {};
  const delta: Record<string, { before: unknown; after: unknown }> = {};
  const beforeDoc = databricksRowToStackDocument(env.before, mapping);
  const afterDoc = databricksRowToStackDocument(env.after, mapping);
  const allFields = new Set<string>([...Object.keys(beforeDoc), ...Object.keys(afterDoc)]);
  for (const field of allFields) {
    if (!deepEqual(beforeDoc[field], afterDoc[field])) {
      delta[field] = { before: beforeDoc[field], after: afterDoc[field] };
    }
  }
  return delta;
}
