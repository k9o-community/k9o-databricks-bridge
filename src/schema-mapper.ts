/**
 * k9o-databricks-bridge — Delta Lake schema mapper.
 *
 * Databricks types (Delta Lake / Spark SQL):
 *   BOOLEAN / TINYINT / SMALLINT / INT / BIGINT
 *   FLOAT / DOUBLE / DECIMAL
 *   STRING / BINARY / DATE / TIMESTAMP / TIMESTAMP_NTZ
 *   ARRAY<T> / MAP<K,V> / STRUCT<...>
 *   VARIANT (preview) / VOID (sentinel)
 *
 * Unity Catalog 3-part fqn: `<catalog>.<schema>.<table>`. Backtick quoting.
 */

import {
  type ColumnMapping as SharedColumnMapping,
  type TableMapping as SharedTableMapping,
  type StackType,
  canonicaliseTypeName,
  validateTableMappingShape,
  mapRowToDocument,
  mapDocumentToRow,
} from "./shared/index.ts";

export type DatabricksType =
  | "boolean" | "tinyint" | "smallint" | "int" | "bigint"
  | "float" | "double" | "decimal"
  | "string" | "binary"
  | "date" | "timestamp" | "timestamp_ntz"
  | "array" | "map" | "struct" | "variant"
  | "void"
  | "unknown";

const DBX_ALIASES: Readonly<Record<string, string>> = {
  "byte": "tinyint",
  "short": "smallint",
  "integer": "int",
  "long": "bigint",
  "real": "float",
  "numeric": "decimal",
  "varchar": "string",
  "char": "string",
  "bool": "boolean",
};

const DBX_KNOWN_SET: ReadonlySet<string> = new Set([
  "boolean", "tinyint", "smallint", "int", "bigint",
  "float", "double", "decimal",
  "string", "binary",
  "date", "timestamp", "timestamp_ntz",
  "array", "map", "struct", "variant", "void",
]);

export type ColumnMapping = SharedColumnMapping<DatabricksType>;
export type TableMapping = SharedTableMapping<DatabricksType>;

export function canonicalDatabricksType(rawType: string): DatabricksType {
  return canonicaliseTypeName(rawType, DBX_ALIASES, DBX_KNOWN_SET) as DatabricksType;
}

export function defaultStackType(t: DatabricksType): StackType {
  switch (t) {
    case "tinyint": case "smallint": case "int": case "bigint":
    case "float": case "double":
      return "number";
    case "decimal":
    case "string": case "binary":
    case "date": case "timestamp": case "timestamp_ntz":
      return "string";
    case "boolean":
      return "boolean";
    case "array": case "map": case "struct": case "variant":
      return "object";
    case "void": case "unknown":
      return "unknown";
    default: {
      const _ex: never = t;
      void _ex;
      return "unknown";
    }
  }
}

export function validateDatabricksTableMapping(t: TableMapping): void {
  validateTableMappingShape(t, DBX_KNOWN_SET as ReadonlySet<DatabricksType>);
  if (!/^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/.test(t.vendorTableFqn)) {
    throw new Error(`Databricks vendorTableFqn must be Unity Catalog "catalog.schema.table" lowercase: got "${t.vendorTableFqn}".`);
  }
}

export function databricksRowToStackDocument(
  row: Record<string, string | null>, mapping: TableMapping,
): Record<string, unknown> {
  return mapRowToDocument(row, mapping, defaultStackType);
}

export function stackDocumentToDatabricksRow(
  doc: Record<string, unknown>, mapping: TableMapping,
): Record<string, string | null> {
  return mapDocumentToRow(doc, mapping, defaultStackType);
}
