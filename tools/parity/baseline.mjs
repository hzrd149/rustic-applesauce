import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { directory, readInventory, revision, snapshot, sourceHash } from './inventory/pin.mjs';

const inventory = readInventory(snapshot);
const library = Object.keys(inventory.cases);
const extras = [
  'apps/examples/src/extra/__tests__/encrypted-storage.test',
  'apps/examples/src/extra/__tests__/history-window.test',
  'apps/examples/src/extra/__tests__/reactive-integration.test',
  'apps/examples/src/extra/__tests__/rumor-database.browser.test',
  'scripts/changeset.test',
];
const files = [...library, ...extras].sort();
const bunFile = 'sqlite/bun/__tests__/event-database.test';
// vitest.browser.config.mts also runs three ordinary Node suites in both engines.
const repeated = [
  'core/helpers/__tests__/url.test',
  'core/helpers/__tests__/url-native.test',
  'relay/operators/__tests__/liveness.test',
];
const browserOnly = files.filter(id => id.endsWith('.browser.test'));
const browsers = [...browserOnly, ...repeated].sort();
const node = files.filter(id => !browserOnly.includes(id));
const digest = value => createHash('sha256').update(value).digest('hex');
const modelHash = '0c6e63604b78a668b8bd282d5bc5ad07e54331dd27a6c3f5c06113b8b2c84960';
const baselineHash = 'd586ed37adead89aecb6224006245215a0c0eab9bf6648d394f5852b32a3e06e';

function fileId(path) {
  const match = path.replaceAll('\\', '/').match(/(?:^|\/)((?:packages\/[^/]+\/src|apps\/examples\/src|scripts)\/.+\.test)\.[cm]?[jt]sx?$/);
  assert(match, 'Unrecognized test file');
  return match[1].replace(/^packages\/([^/]+)\/src\//, '$1/');
}

function vitest(report, expected) {
  assert.equal(report.success, true);
  assert.equal(report.numFailedTestSuites + report.numPendingTestSuites + report.numFailedTests + report.numTodoTests, 0);
  const rows = new Map();
  let total = 0, skipped = 0;
  for (const test of report.testResults) {
    const id = fileId(test.name);
    assert(!rows.has(id), 'Duplicate test file');
    assert.equal(test.status, 'passed');
    // Keep repeated display names. Parameterized cases can share the same title.
    const names = test.assertionResults.map(test => {
      assert.equal(test.status, id === bunFile ? 'skipped' : 'passed');
      assert.equal(typeof test.fullName, 'string');
      return test.fullName;
    }).sort();
    rows.set(id, names);
    total += names.length;
    if (id === bunFile) skipped += names.length;
  }
  assert.deepEqual([...rows.keys()].sort(), expected);
  assert.equal(report.numTotalTests, total);
  assert.equal(report.numPendingTests, skipped);
  assert.equal(report.numPassedTests, total - skipped);
  return Object.fromEntries(expected.map(id => [id, rows.get(id)]));
}

function bun(log, version, expected) {
  assert.equal(log.match(/^bun test v(\S+)/)[1], version);
  assert.deepEqual([...log.matchAll(/^(.+\.test\.ts):\s*$/gm)].map(m => fileId(m[1])), [bunFile]);
  assert.match(log, /^\s*0 fail\s*$/m);
  assert.doesNotMatch(log, /^\s*[1-9]\d* (?:skip|fail|todo)/m);
  const names = [...log.matchAll(/^\(pass\) (.+)$/gm)]
    .map(m => m[1].trim().replace(/ \[[\d.]+(?:ms|µs|s)\]$/, '').replaceAll(' > ', ' ')).sort();
  assert.equal(Number(log.match(/^\s*(\d+) pass\s*$/m)[1]), names.length);
  assert.deepEqual(names, expected);
  return { [bunFile]: names };
}

// Only retain normalized counts and digests. Times, checkout paths, titles and logs stay local.
function assemble({ versions, hashes, passedByFile }) {
  assert.deepEqual(Object.keys(passedByFile).sort(), files);
  assert.deepEqual(Object.keys(versions).sort(), ['bun', 'chromium', 'firefox', 'node', 'playwright', 'pnpm', 'typescript', 'vitest']);
  for (const version of Object.values(versions)) assert.match(version, /^\d+(?:\.\d+){1,3}$/);
  assert.deepEqual(Object.keys(hashes).sort(), ['bun', 'chromium', 'firefox', 'node', 'nspamModel']);
  for (const hash of Object.values(hashes)) assert.match(hash, /^[a-f0-9]{64}$/);
  assert.equal(hashes.nspamModel, modelHash);
  assert.equal(hashes.chromium, hashes.firefox);

  const count = ids => ids.reduce((n, id) => n + passedByFile[id], 0);
  const packages = {};
  for (const id of files) {
    const n = passedByFile[id];
    assert(Number.isSafeInteger(n) && n >= (inventory.cases[id]?.length ?? 1), id);
    const name = id.startsWith('apps/') ? 'apps/examples' : id.split('/')[0];
    packages[name] = (packages[name] ?? 0) + n;
  }
  const totals = {
    files: files.length, passed: count(files), libraryFiles: library.length, libraryPassed: count(library),
    nodePassed: count(node) - passedByFile[bunFile], nodeSkipped: passedByFile[bunFile], bunPassed: passedByFile[bunFile],
    chromiumPassed: count(browsers), firefoxPassed: count(browsers),
    browserOnly: count(browserOnly), browserRepeated: count(repeated),
  };
  return { revision, sourceHash, versions, hashes, totals, packages, passedByFile };
}

export function readReports(dir) {
  const json = name => JSON.parse(readFileSync(join(dir, name + '.json'), 'utf8'));
  return {
    node: json('node-model'), chromium: json('chromium'), firefox: json('firefox'),
    bun: readFileSync(join(dir, 'bun.log'), 'utf8'), versions: json('versions'),
    nspamModel: digest(readFileSync(join(dir, 'nspam/model.txt'))),
  };
}

export function summarize(reports) {
  const v = reports.versions;
  assert.equal(v.revision, revision);
  const versions = {
    node: v.node.replace(/^v/, ''), bun: v.bun, vitest: v.vitest, typescript: v.typescript.replace(/^Version /, ''),
    pnpm: v.pnpm, playwright: v.playwright, chromium: v.browsers['chromium-headless-shell'].version,
    firefox: v.browsers.firefox.version,
  };
  const primary = vitest(reports.node, node);
  const native = bun(reports.bun, versions.bun, primary[bunFile]);
  const chromium = vitest(reports.chromium, browsers);
  const firefox = vitest(reports.firefox, browsers);
  assert.deepEqual(chromium, firefox);
  for (const id of repeated) assert.deepEqual(chromium[id], primary[id]);
  const unique = { ...primary, ...native, ...chromium };
  const hashes = { nspamModel: reports.nspamModel };
  for (const [runtime, rows] of Object.entries({ node: primary, bun: native, chromium, firefox })) {
    hashes[runtime] = digest(JSON.stringify(rows));
  }
  return assemble({ versions, hashes, passedByFile: Object.fromEntries(files.map(id => [id, unique[id].length])) });
}

export function check(reports, write) {
  assert(!write || reports, '--write requires --reports');
  const recorded = write ? null : JSON.parse(readFileSync(join(directory, 'baseline.json'), 'utf8'));
  const actual = reports ? summarize(reports) : assemble(recorded);
  if (write) {
    writeFileSync(write, JSON.stringify(actual, null, 2) + '\n');
  } else {
    assert.equal(digest(JSON.stringify(recorded)), baselineHash, 'Upstream baseline checksum changed');
    assert.deepEqual(actual, recorded);
  }
  return actual.totals;
}

if (import.meta.main) {
  const path = { type: 'string' };
  const { values } = parseArgs({ options: { reports: path, write: path, help: { type: 'boolean' } } });
  if (values.help) {
    console.log(`node tools/parity/baseline.mjs [--reports DIR [--write FILE]]
Check the recorded upstream baseline against the inventory, or rebuild it from
Vitest JSON (node-model.json, chromium.json, firefox.json), plain bun.log,
versions.json and nspam/model.txt. The versions file supplies revision, node,
bun, vitest, typescript, pnpm, playwright and browsers[engine].version for
chromium-headless-shell and firefox.`);
  } else {
    const { passed, files, libraryPassed } = check(values.reports && readReports(values.reports), values.write);
    console.log(`Verified ${passed} recorded passes across ${files} files, including ${libraryPassed} library cases.`);
  }
}
