import { readFileSync } from "node:fs";
import { expect, test } from "@playwright/test";

const read = (path: string) => readFileSync(new URL(path, import.meta.url), "utf8");

function fields(source: string, start: RegExp, field: RegExp) {
  const found = new Map<string, string[]>();
  let name = "";
  for (const line of source.split("\n")) {
    const opened = start.exec(line);
    if (opened) found.set((name = opened[1]), []);
    else if (/^\S/.test(line)) name = "";
    else if (name && field.test(line)) found.get(name)!.push(field.exec(line)![1]);
  }
  return found;
}

test("the types have the fields of core/contracts.py", () => {
  const web = fields(read("../lib/types.ts"), /^export interface (\w+)/, /^ {2}(\w+)\??:/);
  const python = fields(
    read("../../src/pipelinedoco/core/contracts.py"),
    /^class (\w+)\(Contract\)/,
    /^ {4}(\w+):/,
  );
  expect(web.size).toBeGreaterThan(10);
  for (const [name, names] of web) expect([name, ...names]).toEqual([name, ...python.get(name)!]);
});
