import { describe, expect, test, beforeEach } from "bun:test";
import { validateWorkspaceHost, validateWarehousePath, validateUnityCatalogId, validateBridgeConfig, redactCredential } from "../src/auth.ts";
import { canonicalDatabricksType, defaultStackType, validateDatabricksTableMapping, databricksRowToStackDocument, stackDocumentToDatabricksRow, type TableMapping } from "../src/schema-mapper.ts";
import { classifyChangeType, pairUpdateRows, extractDatabricksPosition, normaliseDatabricksEnvelope, extractBeforeAfterDelta, type DatabricksCdcEnvelope } from "../src/cdc.ts";
import { buildInsertStatement, buildUpdateStatement, buildDeleteStatement, buildMergeStatement, resolveConflict, buildAuditLedgerRow } from "../src/writer.ts";
import { install, handleCdcTick, runWriteBack, setAnalyticsDataset, runAnalyticsForwardTick, uninstall, resetAll } from "../src/main.ts";
import { eventToAnalyticsRow } from "../src/analytics-forward.ts";

const mapping: TableMapping = {
  bridgeId: "b1", collectionSlug: "users", vendorTableFqn: "main.public.users",
  columns: [
    { vendorColumn: "id", vendorType: "bigint", k9oField: "id", nullable: false },
    { vendorColumn: "name", vendorType: "string", k9oField: "name", nullable: false },
    { vendorColumn: "active", vendorType: "boolean", k9oField: "active", nullable: false },
    { vendorColumn: "metadata", vendorType: "variant", k9oField: "metadata", nullable: true },
  ],
  primaryKey: ["id"],
};

const config = {
  bridgeId: "b1", workspaceHost: "dbc-xy12.cloud.databricks.com",
  warehousePath: "/sql/1.0/warehouses/abc1234",
  catalog: "main", authMode: "pat" as const,
};

describe("auth", () => {
  test("validateWorkspaceHost", () => {
    expect(() => validateWorkspaceHost("dbc-xy12.cloud.databricks.com")).not.toThrow();
    expect(() => validateWorkspaceHost("adb-xy.azuredatabricks.net")).not.toThrow();
    expect(() => validateWorkspaceHost("ws.gcp.databricks.com")).not.toThrow();
    expect(() => validateWorkspaceHost("")).toThrow();
    expect(() => validateWorkspaceHost("bad.example.com")).toThrow();
  });

  test("validateWarehousePath", () => {
    expect(() => validateWarehousePath("/sql/1.0/warehouses/abc1234")).not.toThrow();
    expect(() => validateWarehousePath("/sql/2.0/warehouses/def5678")).not.toThrow();
    expect(() => validateWarehousePath("")).toThrow();
    expect(() => validateWarehousePath("/wrong/path")).toThrow();
  });

  test("validateUnityCatalogId", () => {
    expect(() => validateUnityCatalogId("main")).not.toThrow();
    expect(() => validateUnityCatalogId("my_catalog")).not.toThrow();
    expect(() => validateUnityCatalogId("")).toThrow();
    expect(() => validateUnityCatalogId("Bad-Case")).toThrow();
    expect(() => validateUnityCatalogId("a".repeat(256))).toThrow();
  });

  test("validateBridgeConfig happy", () => {
    expect(() => validateBridgeConfig(config)).not.toThrow();
  });

  test("redactCredential masks token + clientSecret variants", () => {
    const r = redactCredential({ token: "t", accessToken: "at", clientSecret: "cs", other: "o" });
    expect(r.token).toBe("****");
    expect(r.accessToken).toBe("****");
    expect(r.clientSecret).toBe("****");
    expect(r.other).toBe("o");
  });
});

describe("schema-mapper", () => {
  test("canonicalDatabricksType + Spark aliases", () => {
    expect(canonicalDatabricksType("byte")).toBe("tinyint");
    expect(canonicalDatabricksType("short")).toBe("smallint");
    expect(canonicalDatabricksType("integer")).toBe("int");
    expect(canonicalDatabricksType("long")).toBe("bigint");
    expect(canonicalDatabricksType("real")).toBe("float");
    expect(canonicalDatabricksType("decimal(10,2)")).toBe("decimal");
    expect(canonicalDatabricksType("varchar(255)")).toBe("string");
    expect(canonicalDatabricksType("xml")).toBe("unknown");
  });

  test("defaultStackType — array/map/struct/variant → object", () => {
    expect(defaultStackType("bigint")).toBe("number");
    expect(defaultStackType("decimal")).toBe("string");
    expect(defaultStackType("boolean")).toBe("boolean");
    expect(defaultStackType("variant")).toBe("object");
    expect(defaultStackType("struct")).toBe("object");
    expect(defaultStackType("array")).toBe("object");
    expect(defaultStackType("map")).toBe("object");
    expect(defaultStackType("void")).toBe("unknown");
  });

  test("validateDatabricksTableMapping 3-part Unity Catalog fqn", () => {
    expect(() => validateDatabricksTableMapping(mapping)).not.toThrow();
    expect(() => validateDatabricksTableMapping({ ...mapping, vendorTableFqn: "schema.table" })).toThrow();
    expect(() => validateDatabricksTableMapping({ ...mapping, vendorTableFqn: "Cat.schema.table" })).toThrow();
  });

  test("row/document round-trip + variant as object", () => {
    const doc = databricksRowToStackDocument({ id: "5", name: "Alice", active: "true", metadata: '{"k":"v"}' }, mapping);
    expect(doc.id).toBe(5);
    expect(doc.active).toBe(true);
    expect(doc.metadata).toEqual({ k: "v" });
  });
});

describe("cdc", () => {
  test("classifyChangeType", () => {
    expect(classifyChangeType("insert")).toBe("c");
    expect(classifyChangeType("update_postimage")).toBe("u");
    expect(classifyChangeType("delete")).toBe("d");
    expect(classifyChangeType("update_preimage")).toBe("unknown");
    expect(classifyChangeType("merge")).toBe("unknown");
  });

  test("pairUpdateRows folds by (commitVersion, PK)", () => {
    const rows = [
      { changeType: "update_preimage", commitVersion: "100", pkKey: "id=5", row: { id: "5", name: "Old" } },
      { changeType: "update_postimage", commitVersion: "100", pkKey: "id=5", row: { id: "5", name: "New" } },
      { changeType: "insert", commitVersion: "101", pkKey: "id=6", row: { id: "6" } },
    ];
    const paired = pairUpdateRows(rows);
    expect(paired.length).toBe(1);
    expect(paired[0]?.before?.name).toBe("Old");
    expect(paired[0]?.after?.name).toBe("New");
  });

  const env = (op: "c" | "u" | "d", version: string, row: Record<string, string | null> | null): DatabricksCdcEnvelope => ({
    op,
    source: { commitVersion: version, tsMs: 1700000000000, catalog: "main", table: "main.public.users" },
    before: op === "d" ? row : null,
    after: op === "d" ? null : row,
    receivedAtMs: 1700000001000,
  });

  test("normaliseDatabricksEnvelope", () => {
    const r = normaliseDatabricksEnvelope(env("c", "100", { id: "1", name: "x", active: "true", metadata: null }), new Map([[mapping.vendorTableFqn, mapping]]));
    expect(r?.op).toBe("c");
    expect(r?.commitVersion).toBe("100");
    expect(r?.document?.id).toBe(1);
  });

  test("extractDatabricksPosition numeric", () => {
    const pos = extractDatabricksPosition(env("c", "12345", null));
    expect(pos.kind).toBe("databricks-commit-version");
    expect(pos.numeric).toBe(12345n);
  });

  test("unmapped null + delta on update", () => {
    const e = env("c", "100", { id: "1" });
    e.source.table = "other.s.t";
    expect(normaliseDatabricksEnvelope(e, new Map([[mapping.vendorTableFqn, mapping]]))).toBeNull();
    const upd: DatabricksCdcEnvelope = {
      op: "u",
      source: { commitVersion: "200", tsMs: 1700000000000, catalog: "main", table: "main.public.users" },
      before: { id: "1", name: "Old", active: "true", metadata: null },
      after: { id: "1", name: "New", active: "true", metadata: null },
      receivedAtMs: 1700000001000,
    };
    const delta = extractBeforeAfterDelta(upd, mapping);
    expect("name" in delta).toBe(true);
    expect("active" in delta).toBe(false);
  });
});

describe("writer — Databricks ? + backticks + 3-part Unity Catalog", () => {
  test("INSERT", () => {
    const { statement } = buildInsertStatement(mapping, { id: 5, name: "Alice", active: true, metadata: null });
    expect(statement).toContain("INSERT INTO `main`.`public`.`users`");
    expect(statement).toContain("VALUES (?, ?, ?, ?)");
  });

  test("UPDATE", () => {
    const { statement, values } = buildUpdateStatement(mapping, { id: 5, name: "x", active: false, metadata: null }, { id: 5 });
    expect(statement).toContain("`name` = ?");
    expect(statement).toContain("WHERE `id` = ?");
    expect(values.length).toBe(4);
  });

  test("DELETE", () => {
    const { statement, values } = buildDeleteStatement(mapping, { id: 99 });
    expect(statement).toBe("DELETE FROM `main`.`public`.`users` WHERE `id` = ?");
    expect(values).toEqual(["99"]);
  });

  test("MERGE INTO synthesis", () => {
    const { statement } = buildMergeStatement(mapping, { id: 5, name: "Alice", active: true, metadata: null });
    expect(statement).toContain("MERGE INTO `main`.`public`.`users`");
    expect(statement).toContain("WHEN MATCHED");
    expect(statement).toContain("WHEN NOT MATCHED");
  });

  test("rejects missing PK", () => {
    expect(() => buildDeleteStatement(mapping, {})).toThrow();
    expect(() => buildUpdateStatement(mapping, { name: "x", active: false, metadata: null }, {})).toThrow();
  });

  test("resolveConflict + audit", () => {
    const r = resolveConflict({
      op: "update", vendorTargetFqn: "main.public.users", mapping,
      document: { id: 1, name: "x", active: true, metadata: null }, primaryKeyValues: { id: 1 },
      vendorPreImage: { id: "1", name: "y", active: "false", metadata: null },
      actorRole: "x", endUserId: "y",
    });
    expect(r.decision).toBe("proceed");
    const row = buildAuditLedgerRow("b1", "main.public.users", "update",
      { kind: "applied", statement: "UPDATE", rowsAffected: 1 }, "stack_won",
      { role: "x", endUserId: "y" }, { vendorPosition: "200" });
    expect(row.vendor_position).toBe("200");
  });
});

describe("main", () => {
  beforeEach(() => resetAll());
  test("install + tick + writeback + uninstall", () => {
    install(config, [mapping]);
    const r = handleCdcTick("b1", [
      { op: "c", source: { commitVersion: "100", tsMs: 1700000000000, catalog: "main", table: "main.public.users" }, before: null, after: { id: "1", name: "x", active: "true", metadata: null }, receivedAtMs: 1700000001000 },
    ]);
    expect(r.events.length).toBe(1);
    const w = runWriteBack("b1", { op: "create", vendorTargetFqn: "main.public.users", mapping, document: { id: 5, name: "A", active: true, metadata: null }, primaryKeyValues: { id: 5 }, vendorPreImage: null, actorRole: "x", endUserId: "y" });
    expect(w.statement).toContain("INSERT INTO");
    expect(uninstall("b1")).toBe(true);
  });
});

describe("analytics-forward (LAKE-A10)", () => {
  beforeEach(() => resetAll());
  test("no dataset configured -> null, no call made", async () => {
    install(config, [mapping]);
    const r = await runAnalyticsForwardTick("b1", [
      { op: "c", source: { commitVersion: "100", tsMs: 1700000000000, catalog: "main", table: "main.public.users" }, before: null, after: { id: "1", name: "x", active: "true", metadata: null }, receivedAtMs: 1700000001000 },
    ]);
    expect(r).toBeNull();
  });
  test("eventToAnalyticsRow: insert carries document + metadata", () => {
    install(config, [mapping]);
    const events = handleCdcTick("b1", [
      { op: "c", source: { commitVersion: "100", tsMs: 1700000000000, catalog: "main", table: "main.public.users" }, before: null, after: { id: "1", name: "x", active: "true", metadata: null }, receivedAtMs: 1700000001000 },
    ]).events;
    const row = eventToAnalyticsRow(events[0]!);
    expect(row["_op"]).toBe("c");
    expect(row["_commit_version"]).toBe("100");
    expect(row["name"]).toBe("x");
  });
});
