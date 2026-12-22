import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { after } from "node:test";

// Node's test coverage does not see ES modules running inside Chromium.
// Track V8 source ranges across pages, including the page before a reload.
const dir = new URL("../../../examples/outbox_feed/web/", import.meta.url);
const files = new Map();
function track(path, url) {
  const source = readFileSync(url, "utf8");
  files.set(path, { source, covered: new Uint8Array(source.length) });
}
for (const name of readdirSync(dir).filter(name => name.endsWith(".js"))) track("/" + name, new URL(name, dir));
export const desktopReader = new URL("../../outbox_tauri/reader.js", dir);
track("/desktop/reader.js", desktopReader);

export async function collect(page, { native = false } = {}) {
  for (const script of await page.coverage.stopJSCoverage()) {
    const path = URL.parse(script.url)?.pathname;
    const file = files.get(native && path === "/reader.js" ? "/desktop/reader.js" : path);
    if (!file) continue;
    assert.equal(script.source, file.source);
    const hits = new Uint8Array(file.source.length);
    // Apply enclosing ranges first. An uncalled nested function or branch
    // must override its parent's hit count within this recording.
    const ranges = script.functions.flatMap(fn => fn.ranges);
    ranges.sort((a, b) => a.startOffset - b.startOffset || b.endOffset - a.endOffset);
    for (const { count, startOffset, endOffset } of ranges) {
      hits.fill(Number(count > 0), startOffset, endOffset);
    }
    for (let i = 0; i < hits.length; i++) file.covered[i] |= hits[i];
  }
}

if (process.env.OUTBOX_COVERAGE === "1") {
  after(() => {
    const gaps = [];
    for (const [name, { source, covered }] of files) {
      for (let i = 0; i < covered.length; i++) {
        if (covered[i] || (i > 0 && !covered[i - 1])) continue;
        const line = source.slice(0, i).split("\n").length;
        gaps.push(name + ":" + line);
      }
    }
    assert.deepEqual(gaps, [], "Uncovered browser JavaScript at " + gaps.join(", "));
  });
}
