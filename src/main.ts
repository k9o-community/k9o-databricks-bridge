/**
 * k9o-databricks-bridge — orchestration.
 */

import { type Position, processConsumerTick, comparePositions, withRegisteredPolicy } from "./shared/index.ts";
import { type BridgeConnectionConfig, validateBridgeConfig, redactCredential } from "./auth.ts";
import { type TableMapping } from "./schema-mapper.ts";
import { type DatabricksCdcEnvelope, type NormalisedDatabricksCdcEvent, normaliseDatabricksEnvelope, extractDatabricksPosition, extractDatabricksTxId } from "./cdc.ts";
import { type DatabricksWriteBackRequest, type DatabricksWriteOutcome, resolveConflict, buildInsertStatement, buildUpdateStatement, buildDeleteStatement, buildAuditLedgerRow } from "./writer.ts";
import { forwardToAnalytics, type AnalyticsForwardResult } from "./analytics-forward.ts";

export type InstalledBridge = {
  config: BridgeConnectionConfig;
  mappings: Map<string, TableMapping>;
  conflictPolicies: Map<string, { strategy: string; stackTsField?: string; vendorTsField?: string }>;
  lastConfirmedPosition: Position;
  /** Target analytics dataset slug for runAnalyticsForwardTick. null = not configured (no forward). */
  analyticsDatasetSlug: string | null;
};

const installed = new Map<string, InstalledBridge>();

export function install(config: Partial<BridgeConnectionConfig>, initialMappings: readonly TableMapping[] = []): InstalledBridge {
  validateBridgeConfig(config);
  const bridge: InstalledBridge = {
    config, mappings: new Map(initialMappings.map(m => [m.vendorTableFqn, m])),
    conflictPolicies: new Map(),
    lastConfirmedPosition: { kind: "databricks-commit-version", raw: "", numeric: 0n },
    analyticsDatasetSlug: null,
  };
  installed.set(config.bridgeId, bridge);
  return bridge;
}

/** setAnalyticsDataset — configure (or clear, with null) the analytics forward target. */
export function setAnalyticsDataset(bridgeId: string, datasetSlug: string | null): void {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  bridge.analyticsDatasetSlug = datasetSlug;
}

export function addTableMapping(bridgeId: string, mapping: TableMapping): void {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  bridge.mappings.set(mapping.vendorTableFqn, mapping);
}

export function addConflictPolicy(bridgeId: string, tableFqn: string, policy: { strategy: string; stackTsField?: string; vendorTsField?: string }): void {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  bridge.conflictPolicies.set(tableFqn, policy);
}

export function handleCdcTick(bridgeId: string, envelopes: readonly DatabricksCdcEnvelope[]): { events: NormalisedDatabricksCdcEvent[]; advancedToPosition: Position; txCount: number } {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  const result = processConsumerTick(envelopes, (env) => normaliseDatabricksEnvelope(env, bridge.mappings), extractDatabricksPosition, extractDatabricksTxId);
  if (comparePositions(result.advancedToPosition, bridge.lastConfirmedPosition) > 0) {
    bridge.lastConfirmedPosition = result.advancedToPosition;
  }
  return result;
}

export function runWriteBack(bridgeId: string, req: DatabricksWriteBackRequest): { outcome: DatabricksWriteOutcome; statement?: string; values?: (string | null)[]; auditRow: ReturnType<typeof buildAuditLedgerRow> } {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  const resolution = resolveConflict(withRegisteredPolicy(bridgeId, bridge.conflictPolicies, req));
  if (resolution.decision === "skip") {
    const outcome: DatabricksWriteOutcome = { kind: "skipped", reason: resolution.reason };
    const auditRow = buildAuditLedgerRow(bridgeId, req.vendorTargetFqn, req.op, outcome, resolution.resolution, { role: req.actorRole, endUserId: req.endUserId });
    return { outcome, auditRow };
  }
  const docForWrite = resolution.document ?? req.document;
  if (docForWrite === null && req.op !== "delete") {
    const outcome: DatabricksWriteOutcome = { kind: "skipped", reason: "no document to write" };
    const auditRow = buildAuditLedgerRow(bridgeId, req.vendorTargetFqn, req.op, outcome, resolution.resolution, { role: req.actorRole, endUserId: req.endUserId });
    return { outcome, auditRow };
  }
  let statement: string;
  let values: (string | null)[];
  switch (req.op) {
    case "create": ({ statement, values } = buildInsertStatement(req.mapping, docForWrite!)); break;
    case "update": ({ statement, values } = buildUpdateStatement(req.mapping, docForWrite!, req.primaryKeyValues)); break;
    case "delete": ({ statement, values } = buildDeleteStatement(req.mapping, req.primaryKeyValues)); break;
  }
  const outcome: DatabricksWriteOutcome = { kind: "built", statement };
  const auditRow = buildAuditLedgerRow(bridgeId, req.vendorTargetFqn, req.op, outcome, resolution.resolution, { role: req.actorRole, endUserId: req.endUserId });
  return { outcome, statement, values, auditRow };
}

/**
 * runAnalyticsForwardTick — normalise `envelopes` exactly like
 * handleCdcTick does, then forward the resulting events to this bridge's
 * configured analytics Dataset. Returns null (no call made) when no Dataset
 * is configured — same "nothing to do" shape as an empty tick, not an error.
 */
export async function runAnalyticsForwardTick(
  bridgeId: string,
  envelopes: readonly DatabricksCdcEnvelope[],
): Promise<AnalyticsForwardResult | null> {
  const bridge = installed.get(bridgeId);
  if (!bridge) throw new Error(`bridge "${bridgeId}" not installed`);
  if (!bridge.analyticsDatasetSlug) return null;
  const result = processConsumerTick(envelopes, (env) => normaliseDatabricksEnvelope(env, bridge.mappings), extractDatabricksPosition);
  return forwardToAnalytics(bridge.analyticsDatasetSlug, result.events);
}

export function uninstall(bridgeId: string): boolean { return installed.delete(bridgeId); }
export function resetAll(): void { installed.clear(); }
export { redactCredential };
