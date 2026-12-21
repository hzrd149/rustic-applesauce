import assert from 'node:assert/strict';
import { isDeepStrictEqual } from 'node:util';

const rustTypes = new Set(['struct', 'union', 'enum', 'trait', 'trait_alias', 'type_alias', 'primitive', 'assoc_type', 'extern_type']);
// Fields and constants can themselves hold a callable. A type registration
// alone cannot establish that a mapped JS function or method is implemented.
const callableValues = new Set(['function', 'struct_field', 'constant', 'assoc_const', 'static', 'variant']);

// rustdoc puts every impl on the generic type, including impls written on an
// alias. Match the impl's actual receiver before exposing methods on an alias.
function matches(pattern, value, bindings = new Map()) {
  if (typeof pattern === 'symbol') {
    if (!bindings.has(pattern)) bindings.set(pattern, value);
    return isDeepStrictEqual(bindings.get(pattern), value);
  }
  if (!Array.isArray(pattern)) return pattern === value;
  return Array.isArray(value) && pattern.length === value.length &&
    pattern.every((part, i) => matches(part, value[i], bindings));
}

// Follow public re-exports as well as modules. Looking at doc.paths alone would
// accept private paths and miss renamed imports, including macro-generated ones.
export function publicPaths(doc, callables = new Set()) {
  const { index, root } = doc;
  assert(doc.includes_private === false && index[root]?.name === 'rustic_applesauce', 'Expected public rustic_applesauce rustdoc JSON');
  const paths = new Map();
  function record(path, kind) {
    // Rust can expose the same spelling in its value and type namespaces.
    if (!paths.has(path) || rustTypes.has(kind)) paths.set(path, kind);
    if (callableValues.has(kind)) callables.add(path);
  }
  function receiver(type, scope = new Map()) {
    if (type.generic) return scope.get(type.generic) ?? type.generic;
    if (type.const) return scope.get(type.const.expr) ?? type.const.expr;
    const ref = type.resolved_path;
    if (!ref) return JSON.stringify(type);
    const args = (ref.args?.angle_bracketed?.args ?? []).map(arg => receiver(arg.type ?? arg, scope));
    const target = index[ref.id]?.inner;
    const alias = target?.type_alias;
    if (alias) {
      const params = alias.generics.params.map((p, i) => [p.name, args[i]]);
      return receiver(alias.type, new Map(params));
    }
    return [ref.id, ...args];
  }
  function applies(impl, target) {
    const { params, where_predicates: predicates } = impl.generics;
    // Bounds require trait solving. Keep those on their canonical owner.
    if (predicates.length || params.some(p => p.kind.type?.bounds.length)) return false;
    const scope = new Map(params.map(p => [p.name, Symbol(p.name)]));
    return matches(receiver(impl.for, scope), target);
  }
  function visit(id, prefix, active, alias) {
    if (active.has(id)) return;
    const item = index[id];
    if (!item || item.crate_id !== 0) {
      // An explicit external re-export is public under its local spelling.
      if (alias && doc.paths[id]?.crate_id > 0) record(prefix + alias, doc.paths[id].kind);
      return;
    }
    const next = new Set(active).add(id);
    const { inner } = item;
    if (inner.use) {
      visit(inner.use.id, prefix, next, inner.use.is_glob ? '' : inner.use.name);
      return;
    }
    const name = alias ?? item.name;
    const path = prefix + name;
    if (inner.module) {
      for (const child of inner.module.items) {
        if (index[child]?.visibility === 'public') visit(child, name ? path + '::' : prefix, next);
      }
      return;
    }
    record(path, Object.keys(inner)[0]);
    function include(ids, inherited = false) {
      for (const child of ids ?? []) {
        const field = index[child];
        if (field?.name && (inherited || field.visibility === 'public')) record(path + '::' + field.name, Object.keys(field.inner)[0]);
      }
    }
    const target = inner.type_alias && receiver(inner.type_alias.type);
    const owner = target ? index[target[0]]?.inner : inner;
    if (!owner) return;
    include(owner.struct?.kind?.plain?.fields);
    include(owner.enum?.variants, true);
    include(owner.trait?.items, true);
    for (const implId of Object.values(owner)[0].impls ?? []) {
      const impl = index[implId]?.inner.impl;
      if (impl && !impl.trait && (!target || applies(impl, target))) include(impl.items);
    }
  }
  visit(root, '', new Set(), '');
  return paths;
}

// Index exact paths and unique suffixes. The totals detect truncated, filtered,
// failed, and quiet-format logs instead of interpreting them as empty evidence.
export function passedTests(log) {
  const tests = new Map();
  let passed = 0, expected = 0, summaries = 0, running;
  for (const line of log.split(/\r?\n/)) {
    const suite = line.match(/^running (\d+) tests?$/);
    if (suite) {
      assert.equal(running, undefined, 'Incomplete Cargo test suite');
      running = Number(suite[1]);
    }
    if (line.startsWith('test result:')) {
      const result = line.match(/^test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;/);
      assert(result, 'Failed, filtered, or malformed test report: ' + line);
      assert(running === undefined || running === Number(result[1]), 'Missing or incomplete Cargo test report');
      running = undefined;
      expected += Number(result[1]);
      assert.equal(passed, expected, 'Missing or incomplete Cargo test report');
      summaries++;
    }
    const test = line.match(/^test ([\w:]+)(?: - should panic)? \.\.\. ok$/);
    if (!test) continue;
    passed++;
    const segments = test[1].split('::');
    while (segments.length) {
      const suffix = segments.join('::');
      tests.set(suffix, tests.has(suffix) ? null : test[1]);
      segments.shift();
    }
  }
  assert(running === undefined && summaries && expected === passed && passed > 0, 'Missing or incomplete Cargo test report');
  return { tests, passed };
}

// A platform note explains an open gap. It never removes it from the denominator.
const hosts = [
  ['React', /^react\//],
  ['Browser signer', /^(?:accounts|signers)\/\w+\/(?:extension|serial-port|passkey|amber-clipboard)-/],
  ['Android', /^(?:accounts|signers)\/\w+\/android-native-/],
  ['IndexedDB', /^extra\/messages\/common\/indexed-db-|^wallet\/helpers\/indexed-db-/],
  ['Web Storage', /^wallet\/helpers\/local-storage-/],
  ['Kehto browser shell', /^extra\/kehto\/host\//],
  ['JavaScript SQLite driver', /^sqlite\/(?:better-sqlite3|bun|libsql|native|turso|turso-wasm)\/event-database#\w+EventDatabase(?:\.(?:constructor|db))?$/],
];

const topLevel = new Set(['class', 'enum', 'constant', 'alias', 'function']);
const typeOnly = new Set(['type', 'externalType']);
const rustPath = /^(?:(?:r#)?[a-zA-Z_]\w*::)*(?:r#)?[a-zA-Z_]\w*$/;

// Require the public path and test to belong to the port of this package.
// Shared Rust types cross package boundaries, as do a few upstream suites.
const coreModules = ['casts', 'event', 'factory', 'helpers', 'logger', 'models', 'promise', 'rx', 'store'];
const sharedPaths = {
  accounts: ['signers'], common: ['casts', 'factory', 'helpers', 'store'],
  core: [...coreModules, 'signers'], loaders: ['relay', 'store'], relay: ['event'],
  wallet: ['casts', 'event', 'factory'], 'wallet-connect': ['event', 'helpers'],
};
const sharedTests = {
  core: [...coreModules, 'common', 'sqlite'], relay: ['relay_trace', 'rx'],
};
const sharedSites = new Map([
  ['core/operations/content', 'actions/actions/__tests__/legacy-messages.test'],
  ['core/operations/tags', 'common/operations/__tests__/tags.test'],
  ['core/logger', 'relay/__tests__/relay.test'],
  ['core/helpers/regexp', 'content/helpers/__test__/regexp.test'],
  ['core/observable/chainable', 'common/observable/__tests__/chainable.test'],
  ['relay/group', 'core/observable/__tests__/map-events-to-store.test'],
  ['relay/types', 'core/observable/__tests__/map-events-to-store.test'],
]);

function belongs(pkg, path, shared) {
  const [owner] = path.split('::');
  return owner === pkg.replaceAll('-', '_') || shared[pkg]?.includes(owner);
}

export function audit(inventory, files, evidence, caseFiles = []) {
  const items = new Map(), sites = new Set(), errors = [], linkedTests = new Set(), linkedSites = new Set();
  const { empty = [], compilerProbes = [] } = inventory.testMeta ?? {};
  const runtimeSites = new Set(), referenced = new Set(), caseLinks = [], surfaceChecks = [], differences = [];
  const packages = Object.entries(inventory.packages).map(([pkg, meta]) => ({
    pkg, ...meta, values: 0, external: 0, members: 0, types: 0, cases: 0,
    typeMapped: 0, typeChecked: 0, typeTested: 0,
    mapped: 0, tested: 0, paired: 0, hostGaps: 0, rustTests: new Set(), linkedSites: new Set(), unlinkedSites: 0, differences: 0,
  }));
  const byName = new Map(packages.map(row => [row.pkg, row]));
  for (const [file, declarations] of Object.entries(inventory.api)) {
    const pkg = file.split('/')[0], row = byName.get(pkg);
    for (const [kind, names] of Object.entries(declarations)) {
      const group = topLevel.has(kind) ? 'values' : typeOnly.has(kind) ? 'types' : kind === 'external' ? 'external' : 'members';
      row[group] += names.length;
      for (const name of names) {
        const id = file + '#' + name;
        assert(!items.has(id), 'Duplicate inventory key ' + id);
        items.set(id, { id, kind, pkg, status: group === 'types' ? 'type-unmapped' : 'unmapped' });
      }
    }
  }
  for (const [file, lines] of Object.entries(inventory.cases)) {
    byName.get(file.split('/')[0]).cases += lines.length;
    for (const line of lines) sites.add(file + ':' + line);
  }
  function validLinks(fail, tests, refs, mode, source = refs[0]) {
    const before = errors.length;
    const pkg = source.split('/')[0];
    if (mode !== 'surface' && !tests.length && refs.length) fail('Upstream test sites require a named Rust test');
    for (const site of refs) {
      if (!sites.has(site)) fail('Unknown upstream test ' + site);
      else if (empty.includes(site)) fail('Empty upstream test ' + site);
      else if (compilerProbes.includes(site)) fail('Compile-only test belongs in types.mjs ' + site);
      else if (!site.startsWith(pkg + '/') && sharedSites.get(source.split('#')[0]) !== site.split(':')[0]) {
        fail('Unrelated upstream package for ' + site);
      }
    }
    for (const name of tests) {
      if (!rustPath.test(name) || evidence && !evidence.tests.has(name)) fail('No passing Rust test ' + name);
      else if (evidence && !evidence.tests.get(name)) fail('Ambiguous Rust test ' + name);
      else if (evidence) {
        const path = evidence.tests.get(name);
        const integration = !path.includes('::') && (pkg === 'core' || pkg === 'common');
        if (!integration && !belongs(pkg, path, sharedTests)) fail('Unrelated Rust test for ' + pkg + ': ' + path);
      }
    }
    if (errors.length !== before) return false;
    for (const site of refs) {
      referenced.add(site);
      if (evidence && mode !== 'difference') {
        byName.get(site.split('/')[0]).linkedSites.add(site);
        linkedSites.add(site);
      }
    }
    return true;
  }
  for (const [file, text] of files) {
    for (const [index, line] of text.split(/\r?\n/).entries()) {
      if (!line.trim()) continue;
      const at = file + ':' + (index + 1);
      const fields = line.split('\t');
      const [id, rust, names, references, reason] = fields;
      const item = items.get(id);
      const fail = message => errors.push(at + ': ' + message);
      if (![4, 5].includes(fields.length) || fields.some(f => !f || f !== f.trim())) {
        fail('Expected four tab-separated columns, plus a reason for host gaps, without blank fields');
        continue;
      }
      if (!item) { fail('Unknown upstream ID ' + id); continue; }
      if (item.mapping) { fail(id + ' already mapped at ' + item.mapping); continue; }
      const isType = typeOnly.has(item.kind);
      const tests = isType && names === '-' ? [] : names.split(','), refs = references === '-' ? [] : references.split(',');
      const row = byName.get(item.pkg);
      if (reason) {
        const host = hosts.find(([, pattern]) => pattern.test(id))?.[0];
        if (!host || isType || rust !== '-' || names !== '-' || references !== '-' || /^(?:-|todo|tbd|n\/a)$/i.test(reason)) {
          fail('Host gaps require a host-specific runtime API, three dashes, and a reason');
          continue;
        }
        Object.assign(item, { mapping: at, status: 'host-boundary', host, reason });
        row.hostGaps++;
        continue;
      }
      Object.assign(item, { mapping: at, rust, tests, refs });
      const path = rust.replaceAll('r#', '');
      item.status = 'invalid';
      if (!rustPath.test(rust) || evidence && !evidence.paths.has(path)) { fail('Unknown public Rust path ' + rust); continue; }
      if (isType && evidence && !rustTypes.has(evidence.paths.get(path))) { fail('Expected a public Rust type ' + rust); continue; }
      if (evidence && ['function', 'method'].includes(item.kind) &&
          !(evidence.callables?.has(path) ?? callableValues.has(evidence.paths.get(path)))) {
        fail('Expected a public Rust callable value ' + rust);
        continue;
      }
      if (!belongs(item.pkg, path, sharedPaths)) { fail('Unrelated Rust path for ' + item.pkg + ': ' + path); continue; }
      if (!validLinks(fail, tests, refs, 'api', id)) continue;
      if (isType) {
        row.typeMapped++;
        item.status = 'type-unchecked';
        if (evidence) {
          row.typeChecked++;
          item.status = tests.length ? 'type-tested' : 'type-checked';
          if (tests.length) row.typeTested++;
        }
        continue;
      }
      row.mapped++;
      item.status = 'unchecked';
      if (!evidence) continue;
      row.tested++;
      item.status = refs.length ? 'paired' : 'rust-tested';
      if (refs.length) row.paired++;
      for (const site of refs) runtimeSites.add(site);
      for (const test of tests) {
        row.rustTests.add(evidence.tests.get(test));
        linkedTests.add(evidence.tests.get(test));
      }
    }
  }
  const typeOnlyLinks = [...linkedSites].filter(id => !runtimeSites.has(id));
  // Internal tests and deliberate behavioral differences are independent of
  // public API mappings. A difference needs its own passing regression test.
  for (const [file, text, kind] of caseFiles) {
    for (const [index, line] of text.split(/\r?\n/).entries()) {
      if (!line.trim()) continue;
      const mapping = file + ':' + (index + 1);
      const fail = message => errors.push(mapping + ': ' + message);
      const fields = line.split('\t');
      const [site, names, detail] = fields;
      if (referenced.has(site)) { fail('Upstream site already linked ' + site); continue; }
      if (kind === 'surfaces') {
        if (fields.length !== 3) { fail('Expected a site, required paths and absent paths'); continue; }
        const required = names.split(','), absent = detail.split(',');
        // A missing method is only evidence when its owner is present. Demand
        // a positive control on every owner so a typo cannot satisfy the test.
        const normalize = path => path.replaceAll('r#', '');
        const owner = path => normalize(path).split('::').slice(0, -1).join('::');
        const controls = new Set(required.map(owner));
        const present = new Set(required.map(normalize));
        if (required.some(path => !rustPath.test(path) || !belongs(site.split('/')[0], normalize(path), sharedPaths) ||
            evidence && !evidence.paths.has(normalize(path)))) {
          fail('Missing required public Rust path in ' + names);
          continue;
        }
        if (absent.some(path => !rustPath.test(path) || !controls.has(owner(path)) ||
            present.has(normalize(path)) || evidence && evidence.paths.has(normalize(path)))) {
          fail('Expected absent Rust member with a positive control on the same owner in ' + detail);
          continue;
        }
        if (validLinks(fail, [], [site], 'surface')) {
          surfaceChecks.push({ mapping, site, required, absent, status: evidence ? 'surface-checked' : 'unchecked' });
        }
        continue;
      }
      const reason = detail;
      if (![2, 3].includes(fields.length)) { fail('Expected one upstream site and Rust tests separated by a tab, plus an optional difference reason'); continue; }
      if (fields.length === 3 && (!reason || reason !== reason.trim() || /^(?:-|todo|tbd|n\/a)$/i.test(reason))) {
        fail('Expected a concrete reason for a behavior difference'); continue;
      }
      const tests = names.split(',');
      if (!validLinks(fail, tests, [site], reason ? 'difference' : 'case')) continue;
      if (reason) {
        byName.get(site.split('/')[0]).differences++;
        differences.push({ mapping, site, tests, reason, status: evidence ? 'different' : 'unchecked' });
      } else caseLinks.push({ mapping, site, tests, status: evidence ? 'case-tested' : 'unchecked' });
    }
  }
  const eligible = [...sites].filter(id => !empty.includes(id) && !compilerProbes.includes(id));
  const unmappedSites = eligible.filter(id => !referenced.has(id));
  const unlinkedSites = evidence ? unmappedSites : eligible;
  for (const site of unlinkedSites) byName.get(site.split('/')[0]).unlinkedSites++;
  for (const row of packages) {
    row.rustTests = row.rustTests.size;
    row.linkedSites = row.linkedSites.size;
    row.runtime = row.values + row.external + row.members;
    row.unmapped = row.runtime - row.mapped;
    row.untested = row.runtime - row.tested;
    row.typeUnmapped = row.types - row.typeMapped;
    row.typeUntested = row.types - row.typeTested;
  }
  const total = { pkg: 'Total', rustTests: linkedTests.size, linkedSites: linkedSites.size };
  for (const key of Object.keys(packages[0])) {
    if (!(key in total) && typeof packages[0][key] === 'number') total[key] = packages.reduce((sum, p) => sum + p[key], 0);
  }
  return {
    revision: inventory.revision, testMeta: inventory.testMeta, passed: evidence?.passed,
    packages, total, errors, typeOnlyLinks, caseLinks, surfaceChecks, differences, unmappedSites, unlinkedSites, items: [...items.values()],
  };
}
