/**
 * k9o-databricks-bridge — Databricks workspace + SQL endpoint config.
 *
 * Connection shape: workspace hostname + SQL warehouse path + auth.
 *
 * Auth modes:
 *   - pat: Personal Access Token (Bearer; per-workspace user identity)
 *   - oauth_m2m: OAuth machine-to-machine (service-principal client_id+client_secret)
 *   - azure_ad: Azure AD federated (Azure Databricks workspaces)
 *
 * CDC vehicle: Delta Lake CHANGE_DATA_FEED (CDF) requires `delta.enableChangeDataFeed=true`
 * on the source table; bridge polls SELECT * FROM table_changes('catalog.schema.table',
 * fromVersion). Alternative: Spark structured-streaming readStream with delta source.
 */

import { validateBridgeIdentifier } from "./shared/index.ts";

export type AuthMode = "pat" | "oauth_m2m" | "azure_ad";

export type BridgeConnectionConfig = {
  /** Workspace hostname (e.g. "dbc-xy12.cloud.databricks.com" or "adb-xy.azuredatabricks.net") */
  workspaceHost: string;
  /** SQL warehouse HTTP path (e.g. "/sql/1.0/warehouses/abc1234") */
  warehousePath: string;
  /** Unity Catalog name (3-part fqn root: <catalog>.<schema>.<table>) */
  catalog: string;
  /** Auth mode */
  authMode: AuthMode;
  /** Bridge identifier */
  bridgeId: string;
};

export function validateWorkspaceHost(s: string): void {
  if (!s) throw new Error("workspaceHost is empty.");
  if (!/^[a-z][a-z0-9.-]+(\.cloud\.databricks\.com|\.azuredatabricks\.net|\.gcp\.databricks\.com)$/i.test(s)) {
    throw new Error(`workspaceHost must end with cloud.databricks.com / azuredatabricks.net / gcp.databricks.com: got "${s}".`);
  }
}

export function validateWarehousePath(s: string): void {
  if (!s) throw new Error("warehousePath is empty.");
  if (!/^\/sql\/[0-9]+\.[0-9]+\/warehouses\/[a-z0-9]+$/.test(s)) {
    throw new Error(`warehousePath must match "/sql/<ver>/warehouses/<id>": got "${s}".`);
  }
}

export function validateUnityCatalogId(s: string, kind = "identifier"): void {
  if (!s) throw new Error(`${kind} is empty.`);
  if (s.length > 255) throw new Error(`${kind} exceeds 255-char limit.`);
  if (!/^[a-z_][a-z0-9_]*$/.test(s)) {
    throw new Error(`${kind} must be lowercase letter-start, letters/digits/underscore: got "${s}".`);
  }
}

export function validateBridgeConfig(c: Partial<BridgeConnectionConfig>): asserts c is BridgeConnectionConfig {
  if (!c.bridgeId) throw new Error("bridgeId is required.");
  validateBridgeIdentifier(c.bridgeId, "bridgeId");
  validateWorkspaceHost(c.workspaceHost ?? "");
  validateWarehousePath(c.warehousePath ?? "");
  validateUnityCatalogId(c.catalog ?? "", "catalog");
  c.authMode = c.authMode ?? "pat";
}

export function redactCredential(blob: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = { ...blob };
  for (const k of ["token", "accessToken", "access_token", "clientSecret", "client_secret"]) {
    if (typeof out[k] === "string" && (out[k] as string).length > 0) out[k] = "****";
  }
  return out;
}
