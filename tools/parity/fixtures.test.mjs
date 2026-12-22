import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { root } from "./inventory/pin.mjs";
import { compile } from "./upstream.mjs";
import { streamTraces } from "./streams.mjs";
import { contentTraces } from "./content.mjs";
import { modelTraces } from "./models.mjs";
import { relayTraces } from "./relay.mjs";

test("the pinned TypeScript build reproduces every reference trace", async (t) => {
  const work = mkdtempSync(join(tmpdir(), "applesauce-traces-"));
  t.after(() => rmSync(work, { force: true, recursive: true }));
  const { runtime, source } = compile(work, ["core", "common", "content", "relay"]);
  for (const [name, traces] of [
    ["streams", await streamTraces(source)],
    ["models", await modelTraces(runtime)],
    ["relay", await relayTraces(runtime)],
    ["content", await contentTraces(runtime)],
  ]) {
    const expected = readFileSync(join(root, "tests/parity", name + ".json"), "utf8");
    assert.equal(JSON.stringify(traces, null, 2) + "\n", expected, name + " traces changed");
  }
});
