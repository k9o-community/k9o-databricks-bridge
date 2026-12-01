/**
 * k9o-databricks-bridge — write-back path via Databricks SQL.
 *
 * Databricks SQL uses `?` positional placeholders. Identifier quoting: backtick.
 * Recommendation: use MERGE INTO for upserts; v1.0.0 supports separate INSERT/UPDATE/DELETE.
 */

import {
  resolveConflict as sharedResolveConflict,
  buildAuditLedgerRow as sharedBuildAuditLedgerRow,
  type AuditLedgerRow, type WriteBackRequest, type ConflictResolution, type WriteOutcome,
} from "./shared/index.ts";
import { stackDocumentToDatabricksRow, validateDatabricksTableMapping, type TableMapping } from "./schema-mapper.ts";

export type { ConflictResolution, WriteOutcome };
export type DatabricksWriteOutcome = WriteOutcome;
export type DatabricksWriteBackRequest = Omit<WriteBackRequest, "vendorTargetFqn"> & {
  vendorTargetFqn: string; mapping: TableMapping;
};

export function resolveConflict(req: DatabricksWriteBackRequest): ConflictResolution {
  return sharedResolveConflict(req);
}

export function buildInsertStatement(mapping: TableMapping, document: Record<string, unknown>): { statement: string; values: (string | null)[] } {
  validateDatabricksTableMapping(mapping);
  const row = stackDocumentToDatabricksRow(document, mapping);
  const cols = mapping.columns.filter(c => c.vendorColumn in row);
  if (cols.length === 0) throw new Error("buildInsertStatement: no mappable columns in document");
  const colNames = cols.map(c => `\`${c.vendorColumn}\``).join(", ");
  const placeholders = cols.map(() => "?").join(", ");
  const values = cols.map(c => row[c.vendorColumn] ?? null);
  const statement = `INSERT INTO ${backtickFqn(mapping.vendorTableFqn)} (${colNames}) VALUES (${placeholders})`;
  return { statement, values };
}

export function buildUpdateStatement(mapping: TableMapping, document: Record<string, unknown>, primaryKeyValues: Record<string, unknown>): { statement: string; values: (string | null)[] } {
  validateDatabricksTableMapping(mapping);
  const row = stackDocumentToDatabricksRow(document, mapping);
  const pkSet = new Set(mapping.primaryKey);
  const setCols = mapping.columns.filter(c => c.vendorColumn in row && !pkSet.has(c.vendorColumn));
  if (setCols.length === 0) throw new Error("buildUpdateStatement: no non-PK columns to update");
  const setExpr = setCols.map(c => `\`${c.vendorColumn}\` = ?`).join(", ");
  const setValues = setCols.map(c => row[c.vendorColumn] ?? null);
  const pkCols = mapping.primaryKey;
  const pkColMaps = pkCols.map(pkc => mapping.columns.find(cm => cm.vendorColumn === pkc)!);
  const whereExpr = pkCols.map(c => `\`${c}\` = ?`).join(" AND ");
  const pkValues: (string | null)[] = pkColMaps.map((colMap) => {
    const k9oField = colMap.k9oField;
    const value = primaryKeyValues[k9oField];
    if (value === null || value === undefined) throw new Error(`buildUpdateStatement: primary key value missing for ${k9oField}`);
    return String(value);
  });
  const statement = `UPDATE ${backtickFqn(mapping.vendorTableFqn)} SET ${setExpr} WHERE ${whereExpr}`;
  return { statement, values: [...setValues, ...pkValues] };
}

export function buildDeleteStatement(mapping: TableMapping, primaryKeyValues: Record<string, unknown>): { statement: string; values: (string | null)[] } {
  validateDatabricksTableMapping(mapping);
  const pkCols = mapping.primaryKey;
  const pkColMaps = pkCols.map(pkc => mapping.columns.find(cm => cm.vendorColumn === pkc)!);
  const whereExpr = pkCols.map(c => `\`${c}\` = ?`).join(" AND ");
  const pkValues: (string | null)[] = pkColMaps.map((colMap) => {
    const k9oField = colMap.k9oField;
    const value = primaryKeyValues[k9oField];
    if (value === null || value === undefined) throw new Error(`buildDeleteStatement: primary key value missing for ${k9oField}`);
    return String(value);
  });
  const statement = `DELETE FROM ${backtickFqn(mapping.vendorTableFqn)} WHERE ${whereExpr}`;
  return { statement, values: pkValues };
}

/**
 * buildMergeStatement — MERGE INTO upsert (Databricks-preferred write pattern for CDC sinks).
 */
export function buildMergeStatement(mapping: TableMapping, document: Record<string, unknown>): { statement: string; values: (string | null)[] } {
  validateDatabricksTableMapping(mapping);
  const row = stackDocumentToDatabricksRow(document, mapping);
  const cols = mapping.columns.filter(c => c.vendorColumn in row);
  if (cols.length === 0) throw new Error("buildMergeStatement: no mappable columns");
  const pkSet = new Set(mapping.primaryKey);
  const pkCols = mapping.primaryKey;
  const allCols = cols.map(c => `\`${c.vendorColumn}\``).join(", ");
  const allPlace = cols.map(() => "?").join(", ");
  const values = cols.map(c => row[c.vendorColumn] ?? null);
  const onExpr = pkCols.map(c => `t.\`${c}\` = s.\`${c}\``).join(" AND ");
  const updExpr = cols.filter(c => !pkSet.has(c.vendorColumn)).map(c => `\`${c.vendorColumn}\` = s.\`${c.vendorColumn}\``).join(", ");
  const statement = `MERGE INTO ${backtickFqn(mapping.vendorTableFqn)} t USING (SELECT ${allPlace} AS placeholders, ${allCols}) s ON ${onExpr} WHEN MATCHED THEN UPDATE SET ${updExpr} WHEN NOT MATCHED THEN INSERT (${allCols}) VALUES (${allPlace})`;
  return { statement, values: [...values, ...values] };
}

function backtickFqn(fqn: string): string {
  return fqn.split(".").map(part => `\`${part}\``).join(".");
}

export function buildAuditLedgerRow(
  bridgeId: string, targetTableFqn: string, op: string,
  outcome: DatabricksWriteOutcome, resolution: string,
  actor: { role: string; endUserId: string },
  options?: { vendorPosition?: string; notes?: string; nowMs?: number },
): AuditLedgerRow {
  return sharedBuildAuditLedgerRow(bridgeId, targetTableFqn, op, outcome, resolution, actor, options);
}
