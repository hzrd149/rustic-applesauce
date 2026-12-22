import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

function run(...args) {
  execFileSync(process.execPath, ["vendor.mjs", ...args], { cwd: import.meta.dirname, stdio: "pipe" });
}

test("the bundled Sigport adapters rebuild exactly, include notices and reject drift", t => {
  const dir = mkdtempSync(join(tmpdir(), "outbox-signin-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, "sigport.mjs");
  run("--output", file);
  const bundle = readFileSync(file, "utf8");
  for (const name of ["@sigport/core", "applesauce-relay", "applesauce-signers", "uqr"]) {
    assert.ok(bundle.includes("\n" + name + " "), "Missing notice for " + name);
  }
  run("--check");
  appendFileSync(file, "\n// stale\n");
  assert.throws(() => run("--output", file, "--check"), /Rebuild sigport/);
});
