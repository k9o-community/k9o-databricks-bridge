export {
  type Position,
  parseNumericPosition,
  comparePositions,
  processConsumerTick,
  compareLsnStrings,
  highestLsn,
  type CdcOp,
} from "./cdc-consumer.ts";

export {
  type WriteBackRequest,
  type ConflictResolution,
  resolveConflict,
  withRegisteredPolicy,
  type RegisteredConflictPolicy,
  ExplicitMergeUnsupportedError,
  UnknownConflictStrategyError,
} from "./writer-conflict.ts";

export {
  type ColumnMapping,
  type TableMapping,
  type StackType,
  canonicaliseTypeName,
  validateTableMappingShape,
  mapRowToDocument,
  mapDocumentToRow,
} from "./schema-mapper-helpers.ts";

export { validateBridgeIdentifier } from "./bridge-credential.ts";

export {
  type WriteOutcome,
  type AuditLedgerRow,
  buildAuditLedgerRow,
} from "./audit-emit.ts";

export { deepEqual } from "./deep-equal.ts";

export {
  type DdlEmitter,
  type MigrationTableSpec,
  BRIDGE_CONNECTIONS_SPEC,
  BRIDGE_SYNC_STATE_SPEC,
  BRIDGE_SCHEMA_MAPPINGS_SPEC,
  BRIDGE_CONFLICT_RESOLUTION_POLICIES_SPEC,
  BRIDGE_AUDIT_LEDGER_SPEC,
  ALL_BRIDGE_TABLES,
  PostgresDdlEmitter,
  emitAllBridgeTablesUp,
  emitAllBridgeTablesDown,
} from "./migration-ddl.ts";
