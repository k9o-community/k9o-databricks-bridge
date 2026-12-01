import { describe, expect, test, beforeEach } from "bun:test";
import { install, handleCdcTick, runWriteBack, addConflictPolicy, uninstall, resetAll } from "../src/main.ts";
import { ExplicitMergeUnsupportedError, UnknownConflictStrategyError } from "../src/shared/index.ts";
import type { TableMapping } from "../src/schema-mapper.ts";

const FQN = "main.public.users";
const mapping: TableMapping = {
  bridgeId: "b1", collectionSlug: "users", vendorTableFqn: FQN,
  columns: [
    { vendorColumn: "id", vendorType: "bigint", k9oField: "id", nullable: false },
    { vendorColumn: "name", vendorType: "string", k9oField: "name", nullable: false },
    { vendorColumn: "updated_at", vendorType: "string", k9oField: "updated_at", nullable: false },
  ],
  primaryKey: ["id"],
};

const config = {
  bridgeId: "b1", workspaceHost: "dbc-xy12.cloud.databricks.com",
  warehousePath: "/sql/1.0/warehouses/abc1234",
  catalog: "main", authMode: "pat" as const,
};

function envelope(version: string, id: string) {
  return {
    op: "c" as const,
    source: { commitVersion: version, tsMs: 1700000000000, catalog: "main", table: FQN },
    before: null, after: { id, name: "x", updated_at: "2026-01-01T00:00:00.000Z" },
    receivedAtMs: 1700000001000,
  };
}

function updateRequest(extra: Record<string, unknown> = {}) {
  return {
    op: "update" as const, vendorTargetFqn: FQN, mapping,
    document: { id: 5, name: "A", updated_at: "2026-01-01T00:00:00.000Z" },
    primaryKeyValues: { id: 5 },
    vendorPreImage: { updated_at: "2026-06-01T00:00:00.000Z" },
    actorRole: "x", endUserId: "y",
    ...extra,
  };
}

describe("registered conflict policy", () => {
  beforeEach(() => resetAll());

  test("a policy added with addConflictPolicy is applied by runWriteBack", () => {
    install(config, [mapping]);
    addConflictPolicy("b1", FQN, { strategy: "vector_clock", stackTsField: "updated_at", vendorTsField: "updated_at" });
    const w = runWriteBack("b1", updateRequest());
    // The vendor copy is newer, so the vector_clock policy skips the write.
    expect(w.outcome.kind).toBe("skipped");
    expect(w.auditRow.resolution).toBe("vendor_won");
    expect(w.statement).toBeUndefined();
  });

  test("without a registered policy the default last_write_wins proceeds", () => {
    install(config, [mapping]);
    const w = runWriteBack("b1", updateRequest());
    expect(w.outcome.kind).toBe("built");
    expect(w.auditRow.resolution).toBe("stack_won");
  });

  test("a policy on the request wins over the registered one", () => {
    install(config, [mapping]);
    addConflictPolicy("b1", FQN, { strategy: "vector_clock", stackTsField: "updated_at", vendorTsField: "updated_at" });
    const w = runWriteBack("b1", updateRequest({ policy: { bridgeId: "b1", vendorTargetFqn: FQN, strategy: "last_write_wins" } }));
    expect(w.outcome.kind).toBe("built");
  });

  test("a registered explicit_merge policy is refused, not run as last_write_wins", () => {
    install(config, [mapping]);
    addConflictPolicy("b1", FQN, { strategy: "explicit_merge" });
    expect(() => runWriteBack("b1", updateRequest())).toThrow(ExplicitMergeUnsupportedError);
  });

  test("a registered policy with an unknown strategy is refused", () => {
    install(config, [mapping]);
    addConflictPolicy("b1", FQN, { strategy: "newest_wins" });
    expect(() => runWriteBack("b1", updateRequest())).toThrow(UnknownConflictStrategyError);
  });
});

describe("write-back outcome", () => {
  beforeEach(() => resetAll());

  test("a built statement is reported as built, with no rowsAffected", () => {
    install(config, [mapping]);
    const w = runWriteBack("b1", updateRequest({ vendorPreImage: null }));
    expect(w.outcome.kind).toBe("built");
    expect(w.outcome.statement).toBeTruthy();
    expect(w.outcome.rowsAffected).toBeUndefined();
    expect(w.auditRow.outcome_kind).toBe("built");
    expect(w.auditRow.rows_affected).toBe(0);
    expect(w.auditRow.statement_hash).not.toBe("");
  });

  test("create and delete are also built, never applied", () => {
    install(config, [mapping]);
    for (const op of ["create", "delete"] as const) {
      const w = runWriteBack("b1", updateRequest({ op, vendorPreImage: null }));
      expect(w.outcome.kind).toBe("built");
      expect("rowsAffected" in w.outcome).toBe(false);
    }
    uninstall("b1");
  });
});

describe("handleCdcTick txCount", () => {
  beforeEach(() => resetAll());

  test("counts distinct commit versions, not envelopes", () => {
    install(config, [mapping]);
    const r = handleCdcTick("b1", [envelope("100", "1"), envelope("100", "2"), envelope("101", "3")]);
    expect(r.events.length).toBe(3);
    expect(r.txCount).toBe(2);
  });

  test("an empty tick has no transactions", () => {
    install(config, [mapping]);
    expect(handleCdcTick("b1", []).txCount).toBe(0);
  });
});

