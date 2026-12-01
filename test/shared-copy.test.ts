import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

const HEADER = "// Copy of @k9o-ext/bridge-shared 1.2.3 at b7f579e (one source). Do not edit here.";
const dir = join(import.meta.dir, "..", "src", "shared");
const files = readdirSync(dir).filter((f) => f.endsWith(".ts"));

describe("src/shared copies", () => {
  test("every copied file starts with the copy header", () => {
    for (const f of files.filter((n) => n !== "index.ts")) {
      const first = readFileSync(join(dir, f), "utf8").split("\n")[0];
      expect(first).toBe(HEADER);
    }
  });
  test("no file imports the package", () => {
    for (const f of files) {
      expect(readFileSync(join(dir, f), "utf8")).not.toContain("@k9o-ext/bridge-shared\"");
    }
  });
});
