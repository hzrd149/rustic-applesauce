import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { check, readReports, summarize } from './baseline.mjs';
import { directory, readInventory, revision, snapshot } from './inventory/pin.mjs';

const recorded = JSON.parse(readFileSync(join(directory, 'baseline.json')));
const script = join(import.meta.dirname, 'baseline.mjs');
const run = (...args) => execFileSync(process.execPath, [script, ...args], { encoding: 'utf8', stdio: 'pipe' });

test('the pinned capture accounts for every library suite, including expanded cases', () => {
  const { cases } = readInventory(snapshot);
  const totals = check();
  assert.equal(recorded.revision, revision);
  assert.equal(Object.keys(cases).length, 406);
  assert.equal(Object.values(cases).flat().length, 4097);
  assert.equal(Object.keys(cases).filter(id => recorded.passedByFile[id] > cases[id].length).length, 84);
  assert.equal(totals.libraryPassed, 4828);
  assert.equal(totals.passed, totals.libraryPassed + 16 + 6);
  assert.equal(totals.nodePassed + totals.bunPassed + totals.browserOnly, totals.passed);
  assert.equal(totals.nodeSkipped, totals.bunPassed);
  assert.equal(totals.browserOnly + totals.browserRepeated, totals.chromiumPassed);
  assert.equal(totals.firefoxPassed, totals.chromiumPassed);
  assert.match(run(), /4850 recorded passes across 411 files/);
  const dir = process.env.APPLESAUCE_BASELINE_REPORTS;
  assert.deepEqual(check(dir && readReports(dir)), totals);
  assert.match(run('--help'), /--reports DIR/);
  assert.throws(() => check(undefined, 'unused'), /requires --reports/);
});

// Build portable reporter inputs from real file counts without retaining the raw titles or logs.
function fixture() {
  const { node, bun, chromium, firefox, ...rest } = recorded.versions;
  const versions = { ...rest, revision, node: 'v' + node, bun, browsers: {
    'chromium-headless-shell': { version: chromium }, firefox: { version: firefox },
  } };
  const vitest = () => ({
    success: true, numFailedTestSuites: 0, numPendingTestSuites: 0, numFailedTests: 0, numTodoTests: 0,
    numTotalTests: 0, numPassedTests: 0, numPendingTests: 0, testResults: [],
  });
  const primary = vitest(), browser = vitest();
  for (const [id, count] of Object.entries(recorded.passedByFile)) {
    const skipped = id.startsWith('sqlite/bun/');
    const name = /^(apps|scripts)\//.test(id) ? id : 'packages/' + id.replace('/', '/src/');
    const file = {
      name: 'local-workspace/' + name + '.ts', status: 'passed',
      assertionResults: Array.from({ length: count }, (_, i) => ({
        fullName: 'suite ' + (i % 2), status: skipped ? 'skipped' : 'passed',
      })),
    };
    const selected = id.endsWith('.browser.test') ? [browser] : [primary];
    if (/^core\/helpers\/__tests__\/url(-native)?\.test$/.test(id) ||
      id === 'relay/operators/__tests__/liveness.test') selected.push(browser);
    for (const runner of selected) {
      runner.testResults.push(structuredClone(file));
      runner.numTotalTests += count;
      runner[skipped ? 'numPendingTests' : 'numPassedTests'] += count;
    }
  }
  const log = `bun test v${bun} (local)
packages/sqlite/src/bun/__tests__/event-database.test.ts:
(pass) suite > 1 [12.1ms]
(pass) suite > 0 [0.2ms]
 2 pass
 0 fail`;
  return { versions, node: primary, chromium: browser, firefox: structuredClone(browser), bun: log, nspamModel: recorded.hashes.nspamModel };
}

test('report ingestion preserves duplicate titles and discards private paths, times and stacks', t => {
  const dir = mkdtempSync(join(tmpdir(), 'applesauce-reports-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const data = fixture();
  const expected = summarize(data);
  assert.deepEqual(expected.totals, recorded.totals);
  assert.deepEqual(expected.passedByFile, recorded.passedByFile);
  assert.notEqual(expected.hashes.node, recorded.hashes.node);
  for (const test of data.firefox.testResults.reverse()) {
    test.name = test.name.replaceAll('/', '\\');
    test.assertionResults.reverse();
    test.message = 'private diagnostic';
  }
  const { node, chromium, firefox, versions } = data;
  for (const [name, report] of Object.entries({ 'node-model': node, chromium, firefox, versions })) {
    writeFileSync(join(dir, name + '.json'), JSON.stringify(report));
  }
  writeFileSync(join(dir, 'bun.log'), data.bun);
  mkdirSync(join(dir, 'nspam'));
  writeFileSync(join(dir, 'nspam/model.txt'), 'wrong model');
  const reports = readReports(dir);
  assert.throws(() => summarize(reports));
  assert.throws(() => run('--reports', dir));
  reports.nspamModel = data.nspamModel;
  const target = join(dir, 'capture.json');
  assert.deepEqual(check(reports, target), recorded.totals);
  const result = readFileSync(target, 'utf8');
  assert.deepEqual(JSON.parse(result), expected);
  assert.doesNotMatch(result, /local-workspace|private diagnostic|suite >|\[12.1ms\]/);
  assert.throws(() => check(reports), /deep-equal/);
});

test('failures, unexpected skips, incomplete suites and diverging reruns invalidate a capture', () => {
  for (const change of [
    r => { r.node.success = false; },
    r => { r.node.numFailedTests++; },
    r => { r.node.testResults[0].assertionResults[0].status = 'skipped'; },
    r => { r.node.testResults[0].name = 'outside.test.ts'; },
    r => { r.node.testResults.pop(); },
    r => { r.node.testResults.push(r.node.testResults[0]); },
    r => { r.firefox.testResults[0].assertionResults[0].fullName = 'changed'; },
    r => { r.node.testResults.find(t => t.name.endsWith('/url-native.test.ts')).assertionResults[0].fullName = 'changed'; },
    r => { r.bun = r.bun.replace('0 fail', '1 fail'); },
    r => { r.bun = r.bun.replace('suite > 1', 'suite > 0'); },
    r => { r.versions.node = 'local-workspace/private'; },
    r => { r.versions.revision = 'different'; },
  ]) {
    const reports = fixture();
    change(reports);
    assert.throws(() => summarize(reports));
  }
});
