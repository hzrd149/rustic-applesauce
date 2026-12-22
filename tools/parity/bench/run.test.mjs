import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import test from "node:test";
import { revision } from "../inventory/pin.mjs";

const workload = JSON.parse(readFileSync(join(import.meta.dirname, "workload.json")));

function run(...args) {
  return execFileSync(process.execPath, ["run.mjs", ...args], {
    cwd: import.meta.dirname, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"],
  }).trim();
}

test("smoke compares every checksum without reporting debug timings", () => {
  const count = Object.keys(workload.checksums).length;
  assert.equal(run("--smoke"), `Matched all ${count} checksums against Applesauce ${revision.slice(0, 8)}.`);
  const report = JSON.parse(run("--smoke", "--json"));
  assert.equal(report.smoke, true);
  for (const [name, row] of Object.entries(report.cases)) {
    assert.deepEqual(Object.keys(row), ["label", "checksum"]);
    assert.equal(row.checksum, workload.checksums[name]);
  }
});

test("release JSON preserves all samples and reports interpolated quartiles", () => {
  const report = JSON.parse(run("--json"));
  assert.equal(report.revision, revision);
  assert.equal(report.smoke, false);
  assert.deepEqual(report.workload, workload);
  assert.deepEqual(Object.keys(report.cases), Object.keys(workload.checksums));
  for (const [name, row] of Object.entries(report.cases)) {
    assert.equal(row.checksum, workload.checksums[name]);
    for (const sample of [row.js, row.rust]) {
      const sorted = sample.ns.toSorted((a, b) => a - b);
      assert.equal(sorted.length, 15);
      assert.equal(sample.q1_ms, (sorted[3] + sorted[4]) / 2e6);
      assert.equal(sample.median_ms, sorted[7] / 1e6);
      assert.equal(sample.q3_ms, (sorted[10] + sorted[11]) / 2e6);
    }
  }
});

test("Markdown names the runtime versions and shows both distributions per workload", () => {
  const [machine, summary, header, divider, ...rows] = run().split("\n");
  assert.match(machine, /Node v\d+.*TypeScript \d+.*RxJS \d+.*rustc \d+/);
  assert.match(summary, /15 samples after 5 warmups/);
  assert.equal(header, "| Workload | TS (Node) | Rust (release) |");
  assert.equal(divider, "|---|---:|---:|");
  assert.equal(rows.length, Object.keys(workload.checksums).length);
  for (const row of rows) {
    assert.match(row, /^\| [^|]+ \|(?: \d+\.\d{3} \[\d+\.\d{3}–\d+\.\d{3}\] \|){2}$/);
  }
});
