import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, globSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import test from 'node:test';
import { compilerArtifacts, dependencyDirectories } from '../../../tools/parity/cargo.mjs';
import { audit, passedTests, publicPaths } from '../../../tools/parity/inventory/audit.mjs';
import { root, snapshot, upstreamFiles } from '../../../tools/parity/inventory/pin.mjs';
import { checkout } from '../../../tools/parity/upstream.mjs';

const inventory = {
  packages: { core: {} },
  api: { 'core/helpers': { function: ['a', 'b'], type: ['SomeType'] } },
  cases: { 'core/__tests__/helpers.test': [3] },
};
const evidence = {
  paths: new Map([['helpers::a', 'function'], ['helpers::b', 'function'], ['helpers::SomeType', 'struct']]),
  tests: new Map([['ok', 'helpers::tests::ok'], ['ambiguous', null]]),
};
const pair = 'core/helpers#a\thelpers::a\tok\tcore/__tests__/helpers.test:3';
const local = 'core/helpers#b\thelpers::b\tok\t-';

test('a shared test only counts once and requires explicit mappings', () => {
  const rows = pair + '\r\n' + local + '\ncore/helpers#SomeType\thelpers::SomeType\tok\t-\n';
  const report = audit(inventory, [['test.tsv', rows]], evidence);
  assert.deepEqual(report.errors, []);
  assert.deepEqual(report.items.map(r => r.status), ['paired', 'rust-tested', 'type-tested']);
  assert.equal(report.total.rustTests, 1);
  assert.equal(report.total.tested, 2);
  assert.equal(report.total.typeTested, 1);
  assert.equal(report.total.linkedSites, 1);
  assert.deepEqual(report.unlinkedSites, []);
  assert.deepEqual(report.typeOnlyLinks, []);
  const offline = audit(inventory, [['test.tsv', pair]]);
  assert.deepEqual(offline.unmappedSites, []);
  assert.deepEqual(offline.unlinkedSites, ['core/__tests__/helpers.test:3']);
  assert.equal(offline.total.mapped, 1);
  assert.equal(offline.total.unmapped, 1);
  assert.equal(offline.total.tested, 0);
  assert.deepEqual(offline.items.map(r => r.status), ['unchecked', 'unmapped', 'type-unmapped']);
});

test('type-only links check public types separately and never credit an absent test', () => {
  const link = 'core/helpers#SomeType\thelpers::SomeType\t-\t-';
  const file = [['types.tsv', link]];
  assert.equal(audit(inventory, file).items.at(-1).status, 'type-unchecked');
  const report = audit(inventory, file, evidence);
  assert.equal(report.items.at(-1).status, 'type-checked');
  assert.equal(report.total.typeChecked, 1);
  assert.equal(report.total.typeUnmapped, 0);
  assert.equal(report.total.typeUntested, 1);
  assert.equal(report.total.typeTested, 0);
  assert.equal(report.total.mapped, 0);
  const wrong = [['types.tsv', link.replace('::SomeType', '::a')]];
  assert.match(audit(inventory, wrong, evidence).errors[0], /public Rust type/);
  const badRef = [['types.tsv', link.slice(0, -1) + 'core/__tests__/helpers.test:3']];
  assert.match(audit(inventory, badRef, evidence).errors[0], /named Rust test/);
  const site = 'core/__tests__/helpers.test:3';
  const paired = audit(inventory, [['types.tsv', link.slice(0, -3) + 'ok\t' + site]], evidence);
  assert.deepEqual(paired.typeOnlyLinks, [site]);
  assert.equal(paired.total.linkedSites, 1);
  assert.equal(paired.total.tested, 0);
  assert.deepEqual(paired.unlinkedSites, []);
});

test('internal case links need a passing Rust test and never raise public API totals', () => {
  const site = 'core/__tests__/helpers.test:3';
  const line = site + '\tok';
  const cases = [['private.tsv', line + '\n']];
  const indexed = audit(inventory, [], undefined, cases);
  assert.equal(indexed.caseLinks[0].status, 'unchecked');
  assert.equal(indexed.total.linkedSites, 0);
  const checked = audit(inventory, [], evidence, cases);
  assert.equal(checked.caseLinks[0].status, 'case-tested');
  assert.equal(checked.total.linkedSites, 1);
  assert.equal(checked.total.tested, 0);
  assert.equal(checked.total.paired, 0);
  assert.deepEqual(checked.typeOnlyLinks, []);
  assert.deepEqual(checked.unlinkedSites, []);
  assert.match(audit(inventory, [['public.tsv', pair]], evidence, cases).errors[0], /already linked/);
  for (const [row, error] of [['one', /separated by a tab/], [site + '\tmissing', /No passing/],
    [line + '\n' + line, /already linked/], ['invalid\tok', /Unknown upstream test/]]) {
    assert.match(audit(inventory, [], evidence, [['private.tsv', row]]).errors[0], error);
  }
});

test('a tested difference is reviewed without being counted as matching behavior', () => {
  const site = 'core/__tests__/helpers.test:3';
  const reason = 'The Rust parser rejects nonnumeric input.';
  const rows = [['cases.tsv', site + '\tok\t' + reason]];
  const report = audit(inventory, [], evidence, rows);
  assert.deepEqual(report.errors, []);
  assert.equal(report.total.differences, 1);
  assert.equal(report.differences[0].reason, reason);
  assert.equal(report.differences[0].status, 'different');
  assert.equal(report.total.linkedSites, 0);
  assert.equal(report.total.paired, 0);
  assert.deepEqual(report.caseLinks, []);
  assert.deepEqual(report.unlinkedSites, []);
  const offline = audit(inventory, [], undefined, rows);
  assert.equal(offline.differences[0].status, 'unchecked');
  assert.deepEqual(offline.unlinkedSites, [site]);
  for (const suffix of ['ok\t', 'ok\tTBD', 'ok\t trailing ', 'missing\t' + reason]) {
    const invalid = audit(inventory, [], evidence, [['cases.tsv', site + '\t' + suffix]]);
    assert.equal(invalid.errors.length, 1);
    assert.deepEqual(invalid.unmappedSites, [site]);
    assert.deepEqual(invalid.unlinkedSites, [site]);
    assert.equal(invalid.total.differences, 0);
  }
});

test('rejects invalid rows, links to missing evidence and duplicate mappings', () => {
  for (const [row, error] of [
    ['incorrect', 'four tab-separated'],
    [pair.replace('#a', '#absent'), 'Unknown upstream ID'],
    [pair.replace('::a', '::absent'), 'Unknown public Rust path'],
    [pair.replace('::a', '::SomeType'), 'Expected a public Rust callable value'],
    [pair.replace(':3', ':4'), 'Unknown upstream test'],
    [pair.replace('ok', 'missing'), 'No passing Rust test'],
    [pair.replace('ok', 'ambiguous'), 'Ambiguous Rust test'],
    [pair + '\n' + pair, 'already mapped'],
  ]) {
    const report = audit(inventory, [['file.tsv', row]], evidence);
    assert(report.errors[0].includes(error), report.errors[0]);
  }
});

test('a passing test in an unrelated package cannot stand in for the mapped APIs', () => {
  const proofs = {
    paths: new Map([...evidence.paths, ['wallet::wrong', 'function']]),
    tests: new Map([...evidence.tests, ['wrong', 'wallet::tests::wrong']]),
  };
  const data = {
    ...inventory, packages: { core: {}, wallet: {} },
    cases: { ...inventory.cases, 'wallet/__tests__/wallet.test': [4] },
  };
  for (const [line, reason] of [
    [pair.replace('helpers::a', 'wallet::wrong'), /Unrelated Rust path/],
    [pair.replace('ok', 'wrong'), /Unrelated Rust test/],
    [pair.replace('core/__tests__/helpers.test:3', 'wallet/__tests__/wallet.test:4'), /Unrelated upstream package/],
  ]) {
    const report = audit(data, [['test.tsv', line]], proofs);
    assert.match(report.errors[0], reason);
    assert.equal(report.total.tested, 0);
    assert.equal(report.total.linkedSites, 0);
  }
  const site = 'core/__tests__/helpers.test:3';
  const report = audit(data, [], proofs, [['cases.tsv', site + '\twrong']]);
  assert.match(report.errors[0], /Unrelated Rust test/);
  assert.equal(report.total.linkedSites, 0);
  const integration = { ...proofs, tests: new Map([['roundtrip', 'roundtrip']]) };
  for (const pkg of ['core', 'common', 'wallet']) {
    const suite = pkg + '/__tests__/roundtrip.test';
    const subject = { ...inventory, packages: { core: {}, [pkg]: {} }, cases: { [suite]: [1] } };
    const result = audit(subject, [], integration, [['cases.tsv', suite + ':1\troundtrip']]);
    if (pkg === 'wallet') assert.match(result.errors[0], /Unrelated Rust test/);
    else assert.equal(result.total.linkedSites, 1);
  }
  const shared = { ...inventory, cases: { 'core/observable/__tests__/map-events-to-store.test': [5] },
    packages: { core: {}, relay: {} }, api: { 'relay/group': { function: ['request'] } } };
  const link = 'relay/group#request\trelay::request\trequest\tcore/observable/__tests__/map-events-to-store.test:5';
  const sharedEvidence = { paths: new Map([['relay::request', 'function']]), tests: new Map([['request', 'relay::tests::request']]) };
  assert.equal(audit(shared, [['relay.tsv', link]], sharedEvidence).total.paired, 1);
});

test('public API absence checks require a positive control on every owner', () => {
  const site = 'core/__tests__/helpers.test:3';
  const checks = (line, id = site) => [['api.tsv', id + '\t' + line, 'surfaces']];
  const data = checks('helpers::a\thelpers::removed');
  const offline = audit(inventory, [], undefined, data);
  assert.equal(offline.surfaceChecks[0].status, 'unchecked');
  assert.deepEqual(offline.unlinkedSites, [site]);
  const report = audit(inventory, [], evidence, data);
  assert.equal(report.surfaceChecks[0].status, 'surface-checked');
  assert.deepEqual(report.unlinkedSites, []);
  assert.equal(report.total.linkedSites, 1);
  assert.equal(report.total.tested, 0);
  assert.equal(report.total.rustTests, 0);
  const conflict = checks('helpers::a\thelpers::r#a');
  assert.equal(audit(inventory, [], undefined, conflict).errors.length, 1);
  for (const invalid of [
    checks('helpers::a'), checks('helpers::unknown\thelpers::removed'),
    checks('helpers::a\thelpers::r#b'), checks('helpers::a\tunknown::removed'),
    checks('helpers::a\thelpers::removed', 'core/__tests__/helpers.test:4'),
  ]) {
    const failed = audit(inventory, [], evidence, invalid);
    assert.equal(failed.errors.length, 1);
    assert.deepEqual(failed.surfaceChecks, []);
    assert.deepEqual(failed.unlinkedSites, [site]);
  }
});

test('a JS method cannot be credited by pointing to its containing Rust type', () => {
  const methods = { ...inventory, api: { 'core/helpers': { method: ['SomeType.run'] } } };
  const link = 'core/helpers#SomeType.run\thelpers::SomeType\tok\tcore/__tests__/helpers.test:3';
  const report = audit(methods, [['methods.tsv', link]], evidence);
  assert.match(report.errors[0], /callable value/);
  assert.equal(report.total.tested, 0);
  assert.equal(report.total.linkedSites, 0);
  const callable = link.replace('::SomeType', '::a');
  assert.equal(audit(methods, [['methods.tsv', callable]], evidence).total.tested, 1);
});

test('failed, filtered, incomplete or ambiguous Rust tests never pass the evidence gate', () => {
  const log = 'test first::one ... ok\ntest second::one - should panic ... ok\n' +
    'test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0s';
  const report = passedTests(log);
  assert.equal(report.tests.get('one'), null);
  assert.equal(report.tests.get('second::one'), 'second::one');
  assert.throws(() => passedTests(log.replace('2 passed', '3 passed')), /incomplete/);
  assert.throws(() => passedTests(log.replace('0 filtered', '1 filtered')), /filtered/);
  assert.throws(() => passedTests(log.replace('0 ignored', '1 ignored')), /filtered/);
  assert.equal(passedTests('running 2 tests\n' + log).passed, 2);
  assert.throws(() => passedTests('running 1 test\n' + log), /incomplete/);
  assert.throws(() => passedTests(log + '\nrunning 3 tests\n'), /incomplete/);
  assert.throws(() => passedTests('running 2 tests\nrunning 2 tests\n' + log), /Incomplete/);
  assert.throws(() => passedTests(log.replace('result: ok.', 'result: FAILED.')), /Failed/);
  assert.throws(() => passedTests(''), /incomplete/);
});

test('pinned case totals, blocked import paths, merged members and aliases remain visible', () => {
  const data = JSON.parse(readFileSync(snapshot));
  const result = audit(data, []);
  assert.equal(result.packages.length, 13);
  assert.equal(result.total.entrypoints, 679);
  assert.equal(result.total.values, 2281);
  assert.equal(result.total.members, 2778);
  assert.equal(result.total.external, 44);
  assert.equal(result.total.types, 891);
  assert.equal(result.total.cases, 4097);
  const typeTests = Object.values(data.typeTests);
  assert.equal(typeTests.length, 8);
  assert.equal(typeTests.flatMap(t => t.assertions).length, 58);
  assert.equal(typeTests.flatMap(t => t.satisfies).length, 9);
  assert.equal(typeTests.flatMap(t => t.rejections).length, 30);
  assert.deepEqual(result.testMeta, {
    parameterized: 278,
    conditional: ['extra/nspam/__tests__/model.test:35'],
    empty: ['accounts/__tests__/account.test:96'],
    compilerProbes: ['core/casts/__tests__/rumor-cast.test:71'],
    typeAssertions: ['core/observable/__tests__/combine-latest-by.test:175', 'extra/messages/common/__tests__/drafts.test:340'],
    exportSnapshots: 52,
    typeReexports: {
      'core/helpers/__tests__/exports.test:5': ['EventTemplate', 'NostrEvent', 'UnsignedEvent', 'VerifiedEvent'],
      'react/hooks/__tests__/exports.test:5': ['ComponentMap'],
    },
  });
  assert.equal(result.total.unlinkedSites, 4095);
  assert(result.unlinkedSites.includes(result.testMeta.conditional[0]));
  for (const [site, expected] of [[result.testMeta.empty[0], /Empty upstream test/], [result.testMeta.compilerProbes[0], /Compile-only/]]) {
    assert(!result.unlinkedSites.includes(site));
    const row = 'accounts/account#BaseAccount\taccounts::BaseAccount\tok\t' + site;
    assert.match(audit(data, [['test.tsv', row]]).errors[0], expected);
  }
  assert(!data.cases['core/models/__tests__/timeline-claims.test'].includes(57));
  assert.equal(result.total.unmapped, 5103);
  assert(!Object.keys(data.api).some(f => f.startsWith('loaders/helpers/internal/')));
  assert.equal(data.packages['wallet-connect'].entrypoints, 21);
  assert.deepEqual(data.cases['wallet-connect/__tests__/exports.test'], [5, 11]);
  assert(data.api['core/helpers/filter'].function.includes('isNeverMatchingFilter'));
  assert(data.api['common/casts/user'].extension.includes('User.reports$'));
  assert(!data.api['relay/pool'].method.includes('RelayPool.liveGroup'));
  assert.equal(data.aliases['actions/action-runner#ActionHub'], 'actions/action-runner#ActionRunner');
});

test('host boundaries retain the reason and never count as implemented or tested', () => {
  const data = JSON.parse(readFileSync(snapshot));
  const reason = 'React supplies hook dispatch and commit-time cleanup inside its renderer.';
  const hook = 'react/hooks/use-observable#useSubscription';
  const note = hook + '\t-\t-\t-\t' + reason;
  const report = audit(data, [['react.tsv', note]], evidence);
  assert.deepEqual(report.errors, []);
  const item = report.items.find(row => row.id === hook);
  assert.equal(item.status, 'host-boundary');
  assert.equal(item.reason, reason);
  assert.equal(report.total.hostGaps, 1);
  assert.equal(report.total.runtime, report.total.unmapped);
  assert.equal(report.total.runtime, report.total.untested);
  const invalid = note.replace(hook, 'core/helpers/event#getReplaceableIdentifier');
  assert.match(audit(data, [['bad.tsv', invalid]], evidence).errors[0], /host-specific/);
  assert.match(audit(data, [['bad.tsv', note.replace(reason, '-')]], evidence).errors[0], /reason/);
});

test('cyclic re-exports terminate and invalid source trees fail the digest check', t => {
  const index = {
    0: { crate_id: 0, name: 'rustic_applesauce', inner: { module: { items: [1] } } },
    1: { crate_id: 0, visibility: 'public', inner: { use: { id: 0, name: 'cycle' } } },
  };
  assert.deepEqual(publicPaths({ index, root: 0, includes_private: false }), new Map());
  const temp = mkdtempSync(join(tmpdir(), 'rustic-input-'));
  t.after(() => rmSync(temp, { force: true, recursive: true }));
  mkdirSync(join(temp, 'packages/core/src'), { recursive: true });
  writeFileSync(join(temp, 'packages/core/src/index.ts'), 'export const extra = 1;');
  assert.throws(() => upstreamFiles(temp), /Expected unmodified/);
});

test('generator compares the pinned checkout and writes a reproducible snapshot', t => {
  const script = join(root, 'tools/parity/inventory/generate.mjs');
  const cwd = mkdtempSync(join(tmpdir(), 'rustic-snapshot-'));
  t.after(() => rmSync(cwd, { force: true, recursive: true }));
  const env = { ...process.env };
  delete env.APPLESAUCE_ROOT;
  const run = (...args) => spawnSync(process.execPath, [script, ...args], { cwd, env, encoding: 'utf8' });
  assert.equal(run().status, 1);
  assert.equal(run('--upstream', cwd, '--help').status, 0);
  const source = process.env.APPLESAUCE_ROOT ? resolve(process.env.APPLESAUCE_ROOT) : checkout(cwd);
  assert.equal(upstreamFiles(source).length, 1180);
  for (const flags of [[], ['--write', 'generated.json']]) {
    const r = run('--upstream', source, ...flags);
    assert.equal(r.status, 0, r.stderr);
  }
  assert.deepEqual(readFileSync(join(cwd, 'generated.json')), readFileSync(snapshot));
});

test('the CLI follows compiler-visible aliases, macros and globs and retains all gaps', t => {
  const cwd = mkdtempSync(join(tmpdir(), 'rustic-inventory-'));
  t.after(() => rmSync(cwd, { force: true, recursive: true }));
  const cli = join(root, 'tools/parity/inventory/check.mjs');
  const fixture = 'tests/parity/inventory';
  mkdirSync(join(cwd, fixture, 'mappings'), { recursive: true });
  cpSync(snapshot, join(cwd, fixture, 'upstream.json'));
  mkdirSync(join(cwd, 'src'));
  writeFileSync(join(cwd, 'Cargo.toml'), '[package]\nname="rustic-applesauce"\nversion="0.0.0"\nedition="2024"\n');
  writeFileSync(join(cwd, 'Cargo.lock'), 'version = 4\n[[package]]\nname = "rustic-applesauce"\nversion = "0.0.0"\n');
  const modules = Object.keys(JSON.parse(readFileSync(snapshot)).packages).map(pkg => pkg.replaceAll('-', '_'));
  const exports = modules.map(name => `
    pub mod ${name} {
      pub use super::{Alias, Index};
      #[test] fn can_read() {
        let _ = Alias::read;
        assert!(Index::<u8, u8>::new().is_empty());
      }
    }`).join('\n');
  writeFileSync(join(cwd, 'src/lib.rs'), `
    ${exports}
    mod private {
      pub struct Item { pub value: u8, hidden: u8 }
      pub type NAME = u8;
      pub const NAME: NAME = 1;
      macro_rules! reader { () => { pub fn read(&self) -> u8 { self.hidden } }; }
      impl Item { reader!(); }
      pub enum Action { Start }
      pub trait Consumer { fn consume(&self); }
      #[test] fn can_read() { assert_eq!(Item { value: 1, hidden: 2 }.read(), 2); }
    }
    pub use private::Item as Alias;
    pub use std::collections::BTreeMap as Index;
    pub mod nested { pub use super::private::*; }
    pub struct Kind<const N: u8>;
    pub struct Factory<T = ()>(pub T);
    pub type Wrapped<const N: u8> = Factory<Kind<N>>;
    pub type NoteFactory = Wrapped<1>;
    pub type BadgeFactory = Wrapped<2>;
    pub type Bytes = Factory<u8>;
    pub type Generic<T> = Factory<T>;
    pub type Scalar = u16;
    pub type External = Vec<u8>;
    impl Factory { pub fn plain() {} }
    impl Factory<u8> { pub fn bytes() {} }
    impl<T> Factory<T> { pub fn shared() {} }
    impl<T: Clone> Factory<T> { pub fn bounded() {} }
    impl<T> Factory<T> where T: Send { pub fn conditional() {} }
    impl<const N: u8> Factory<Kind<N>> { pub fn kind() {} }
    impl NoteFactory { pub fn note() {} }
    impl BadgeFactory { pub fn badge() {} }
    pub struct Pair<A, B>(A, B);
    impl<T> Pair<T, T> { pub fn same() {} }
    pub type Mixed = Pair<u8, u16>;
    pub type Equal = Pair<u8, u8>;
  `);
  const mapping = fixture + '/mappings/example.tsv';
  writeFileSync(join(cwd, mapping), 'core/helpers/event#getReplaceableIdentifier\tcore::Alias::read\tcore::can_read\t-\n' +
    'core/logger#LogRecord\tcore::Alias\t-\t-\ncore/logger#LoggerSink\tcore::Index\tcore::can_read\t-\n');
  function run(args, expected = 0) {
    const env = { ...process.env, CARGO_TARGET_DIR: join(cwd, 'target') };
    delete env.APPLESAUCE_ROOT;
    const r = spawnSync(process.execPath, [cli, '--project', cwd, ...args], { cwd, env, encoding: 'utf8' });
    assert.equal(r.status, expected, r.stderr);
    return r.stdout + r.stderr;
  }
  assert.match(run(['--help']), /inventory-only/);
  assert.match(run(['--inventory-only', '--mapping', mapping]), /unchecked/);
  assert.match(run(['--mapping', mapping], 1), /requires/);
  assert.match(run(['--inventory-only', '--deny-untested'], 1), /cannot validate/);
  assert.match(run(['--inventory-only', '--deny-untested-types'], 1), /cannot validate/);
  assert.match(run(['--inventory-only', '--deny-unlinked-sites'], 1), /cannot validate/);
  assert.match(run(['--inventory-only', '--rustdoc', 'fake'], 1), /cannot validate/);
  assert.match(run(['--upstream', cwd], 1), /Expected unmodified/);
  assert.match(run(['--types', '--json', 'report.json']), /Rust type verified/);
  const result = JSON.parse(readFileSync(join(cwd, 'report.json')));
  assert.equal(result.total.tested, 1);
  assert.equal(result.total.typeChecked, 2);
  assert.equal(result.total.typeTested, 1);
  assert.equal(result.total.unmapped, 5102);
  const doc = 'target/doc/rustic_applesauce.json';
  const callables = new Set();
  const paths = publicPaths(JSON.parse(readFileSync(join(cwd, doc))), callables);
  for (const name of ['Alias::read', 'Index', 'nested::Item::value', 'nested::Action::Start', 'nested::Consumer::consume']) assert(paths.has(name), name);
  assert(!paths.has('private::Item') && !paths.has('Alias::hidden'));
  assert.equal(paths.get('nested::NAME'), 'type_alias');
  assert(callables.has('nested::NAME'));
  for (const name of ['NoteFactory::note', 'NoteFactory::shared', 'NoteFactory::kind',
    'BadgeFactory::badge', 'Bytes::bytes', 'Equal::same']) assert(paths.has(name), name);
  for (const name of ['NoteFactory::badge', 'NoteFactory::plain', 'NoteFactory::bounded',
    'BadgeFactory::note', 'Bytes::kind', 'Generic::bytes', 'Mixed::same']) assert(!paths.has(name), name);
  const passed = modules.map(name => 'test ' + name + '::can_read ... ok').join('\n');
  writeFileSync(join(cwd, 'log'), passed + '\ntest result: ok. ' + modules.length +
    ' passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;');
  const reuse = ['--rustdoc', doc, '--test-log', 'log'];
  run(reuse);
  run([...reuse, '--deny-unmapped'], 1);
  run([...reuse, '--deny-untested'], 1);
  assert.match(run([...reuse, '--deny-unlinked-sites'], 1), /4095 eligible sites unlinked/);
  mkdirSync(join(cwd, fixture, 'cases'));
  writeFileSync(join(cwd, fixture, 'cases/internal.tsv'), 'accounts/__tests__/account.test:15\taccounts::can_read\n');
  assert.match(run(reuse), /4094 eligible sites unlinked/);
  mkdirSync(join(cwd, fixture, 'surfaces'));
  writeFileSync(join(cwd, fixture, 'surfaces/api.tsv'), 'relay/__tests__/pool.test:621\trelay::Alias::read\trelay::Alias::removed\n');
  assert.match(run([...reuse, '--deny-unlinked-sites'], 1), /4093 eligible sites unlinked.*1 through public API checks/);
  writeFileSync(join(cwd, fixture, 'cases/internal.tsv'), 'accounts/__tests__/account.test:15\taccounts::can_read\tUses explicit cleanup.\n');
  assert.match(run(reuse), /different.*Uses explicit cleanup/);
  run([...reuse, '--deny-unmapped-types'], 1);
  // Isolate the two type gates. The synthetic fixture has a public type for
  // every declaration but the first row lacks a linked test.
  const typeRows = result.items.filter(item => item.status.startsWith('type-'))
    .map(item => {
      const owner = item.pkg.replaceAll('-', '_');
      return item.id + '\t' + owner + '::Alias\t' + owner + '::can_read\t-';
    }).join('\n');
  writeFileSync(join(cwd, mapping), typeRows.replace(/\t\w+::can_read\t/, '\t-\t'));
  run([...reuse, '--deny-unmapped-types']);
  assert.match(run([...reuse, '--types', '--deny-untested-types'], 1), /Total \| 891 \| 891 \| 891 \| 890 \| 0 \| 1/);
  writeFileSync(join(cwd, mapping), typeRows);
  run([...reuse, '--deny-untested-types']);
  writeFileSync(join(cwd, mapping), 'invalid');
  assert.match(run(['--inventory-only'], 1), /tab-separated/);
  writeFileSync(join(cwd, fixture, 'upstream.json'), '{}');
  assert.match(run(['--inventory-only'], 1), /checksum/);
});

test('Cargo artifact directories include indirect crates and deduplicate shared outputs', () => {
  const messages = [
    { reason: 'compiler-artifact', filenames: ['shared dir/liba.rmeta', 'shared dir/liba.rlib'] },
    { reason: 'compiler-message', message: { rendered: 'warning' } },
    { reason: 'compiler-artifact', filenames: ['indirect/out/libb.rmeta'] },
    { reason: 'compiler-artifact', filenames: ['shared dir/libc.so'] },
    { reason: 'build-finished', success: true },
  ];
  const artifacts = compilerArtifacts(messages.map(row => JSON.stringify(row)).join('\r\n') + '\r\n');
  assert.deepEqual(artifacts, [messages[0], messages[2], messages[3]]);
  assert.deepEqual(dependencyDirectories(artifacts), ['shared dir', 'indirect/out']);
});

test('compile probes require passing controls and every expected error at its own line', t => {
  const cwd = mkdtempSync(join(tmpdir(), 'rustic-consumer-'));
  t.after(() => rmSync(cwd, { force: true, recursive: true }));
  const cli = join(root, 'tools/parity/inventory/types.mjs');
  const source = join(cwd, 'tests/parity/types/contracts.rs');
  const target = join(cwd, 'target');
  mkdirSync(join(cwd, 'tests/parity/types'), { recursive: true });
  mkdirSync(join(cwd, 'src'));
  // The consumer must find indirect crates in both shared and per-crate Cargo directories.
  mkdirSync(join(cwd, 'support/src'), { recursive: true });
  writeFileSync(join(cwd, 'support/Cargo.toml'), '[package]\nname="support"\nversion="0.0.0"\nedition="2024"\n');
  writeFileSync(join(cwd, 'support/src/lib.rs'), 'pub struct Consumer;');
  writeFileSync(join(cwd, 'Cargo.toml'), '[package]\nname="rustic-applesauce"\nversion="0.0.0"\nedition="2024"\n[dependencies]\nsupport={path="support"}\n');
  writeFileSync(join(cwd, 'Cargo.lock'), 'version = 4\n[[package]]\nname = "rustic-applesauce"\nversion = "0.0.0"\ndependencies = ["support"]\n[[package]]\nname = "support"\nversion = "0.0.0"\n');
  writeFileSync(join(cwd, 'src/lib.rs'), 'pub use support::Consumer;');
  function run(src, args, expected = 0) {
    writeFileSync(source, src);
    const env = { ...process.env, CARGO_TARGET_DIR: join(cwd, 'target') };
    const r = spawnSync(process.execPath, [cli, '--project', cwd, ...args], { cwd, env, encoding: 'utf8' });
    assert.equal(r.status, expected, r.stderr);
    return r.stdout + r.stderr;
  }
  assert.match(run('', ['--help']), /Positive controls/);
  const baseline = readFileSync(join(root, 'tests/parity/types/contracts.rs'), 'utf8');
  const ids = [...baseline.matchAll(/\/\/ reject \S+ \S+ (\S+)/g)].map(m => m[1]);
  const controls = [...baseline.matchAll(/\/\/ control \S+/g)].map(m => m[0]);
  const check = 'let _: u8 = "string";';
  const positive = controls.map((marker, i) => marker + '\npub fn positive_' + i + '() { let _ = rustic_applesauce::Consumer; }');
  const src = positive.join('\n') + '\n#[cfg(rejections)] fn negative() {\n' +
    ids.map(id => '// reject E0308 u8 ' + id + '\n' + check).join('\n') + '\n}';
  assert.match(run(src, ['--json', 'report.json']), /all 31/);
  const report = JSON.parse(readFileSync(join(cwd, 'report.json')));
  assert.equal(report.controls.length, 10);
  assert.equal(report.checks.length, 31);
  assert(report.checks.every(c => c.error === 'E0308'));
  const metadata = name => join(target, globSync('**/lib' + name + '-*.rmeta', { cwd: target })[0]);
  const rmeta = metadata('rustic_applesauce');
  const reuse = ['--rmeta', rmeta, '--deps', dirname(rmeta), '--deps', dirname(metadata('support'))];
  assert.match(run(src, reuse), /all 31/);
  assert.match(run(src.replace(controls[0], ''), reuse, 1), /Incorrect set of positive controls/);
  assert.match(run(src.replace(positive[0], controls[0]), reuse, 1), /Missing positive control/);
  assert.match(run(src.replace(ids[0], ids[1]), reuse, 1), /Incorrect set/);
  assert.match(run(src.replace('::Consumer', '::Invalid'), reuse, 1), /Positive controls failed/);
  assert.match(run(src.replace('E0308', 'E0599'), reuse, 1), /Unexpected error/);
  assert.match(run(src.replace('u8 ', 'wrong-token '), reuse, 1), /Wrong diagnostic/);
  assert.match(run(src.replace(check, ''), reuse, 1), /Expected rejection for/);
  assert.match(run(src.replaceAll(check, ''), reuse, 1), /Expected compile errors/);
});
