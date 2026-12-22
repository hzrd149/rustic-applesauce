import { execFileSync } from 'node:child_process';
import { globSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join, relative, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { audit, passedTests, publicPaths } from './audit.mjs';
import { readInventory, root as checkout, upstreamFiles } from './pin.mjs';

const flag = { type: 'boolean' }, path = { type: 'string' };
const { values: options } = parseArgs({ options: {
  help: flag, 'inventory-only': flag, 'deny-unmapped': flag, 'deny-untested': flag,
  types: flag, 'deny-unmapped-types': flag, 'deny-untested-types': flag, 'deny-unlinked-sites': flag,
  upstream: { ...path, default: process.env.APPLESAUCE_ROOT }, rustdoc: path,
  'test-log': path, mapping: path, json: path, project: { ...path, default: checkout },
} });
if (options.help) {
  console.log(`node tools/parity/inventory/check.mjs [options]
Checks explicit evidence against the pinned API and actual passing Rust tests.
Default runs cargo test and reads public rustdoc JSON. Node 22.19+ is required.
  --inventory-only   Check TSV IDs and upstream test sites without building Rust.
                     JSON unmappedSites lists cases without even an unchecked link
  --mapping FILE     Validate one TSV in inventory-only mode
  --project PATH     Check a separate Rust checkout and its mapping files
  --upstream PATH    Verify source digest (or set APPLESAUCE_ROOT)
  --rustdoc FILE     Reuse cargo rustdoc JSON from this exact tree
  --test-log FILE    Reuse unfiltered 'cargo test --locked --all-features --lib --bins --tests'
                     output from this exact tree, using default pretty format without ANSI colors
  --deny-unmapped    Fail if any runtime item lacks an explicit mapping
  --deny-untested    Fail if any runtime item lacks a passing Rust test
  --deny-unlinked-sites  Require Rust tests or API checks for all nonempty Vitest cases
                     except the compile-only rejection checked by types.mjs
  --types            Show separate type-only mapping and validation totals by package
  --deny-unmapped-types  Fail if a type-only export lacks an explicit Rust type
  --deny-untested-types  Fail if a type-only export lacks a passing Rust test
  --json FILE        Write all IDs, individual statuses, evidence links and unresolved gaps
Run generate.mjs --help for the upstream refresh command.
Each tests/parity/inventory/mappings/*.tsv row has four tab-separated fields, no header:
package/source#Export, public Rust path, comma-separated unique test names, and
comma-separated upstream package/test-file.test:line sites (or - when absent).
Use Class.member for instance members and Class::member for static members.
Types are checked against the public Rust type namespace. For a type with
no behavioral test, use a public Rust type path and two dashes.
Only genuine JS host boundaries may use five columns: TS ID, -, -, -, and
a concrete reason. They remain part of the unmapped and untested counts.
Internal helpers and namespace checks without a single public export can use cases/*.tsv.
Give one upstream site and a comma-separated list of Rust tests separated by a tab.
These count only as case links. They must not duplicate a site in mappings/*.tsv.
For intentional differences add a third field explaining the changed behavior.
A difference requires a passing Rust test. It is reported separately from links.
For API absence tests, surfaces/*.tsv records a site, required public paths
and forbidden paths. Each forbidden path needs a positive control on the same
owner. Use tabs between fields and commas between paths.
A paired row links a passing Rust test to a reviewed upstream test site. Neither
matching names nor a paired row asserts equal behavior or that Vitest ran.`);
  process.exit(0);
}

const root = resolve(options.project);
const directory = join(root, 'tests/parity/inventory');
const read = file => readFileSync(file, 'utf8');
function cargo(args, env = process.env) {
  return execFileSync('cargo', args, { cwd: root, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'], maxBuffer: 64 << 20 });
}
function compilerOutput() {
  // Scope the unstable JSON output option to this rustdoc invocation only.
  cargo(['rustdoc', '--locked', '--all-features', '--lib', '--', '-Z', 'unstable-options', '--output-format', 'json'],
    { ...process.env, RUSTC_BOOTSTRAP: 'rustic_applesauce' });
  const meta = JSON.parse(cargo(['metadata', '--locked', '--format-version', '1', '--no-deps']));
  return join(meta.target_directory, 'doc', 'rustic_applesauce.json');
}
function main() {
  const offline = options['inventory-only'];
  if (options.mapping && !offline) throw Error('--mapping requires --inventory-only');
  if (offline && (options.rustdoc || options['test-log'] || options['deny-untested'] ||
      options['deny-untested-types'] || options['deny-unlinked-sites'])) {
    throw Error('--inventory-only cannot validate Rust evidence');
  }
  if (options.upstream) upstreamFiles(resolve(options.upstream));
  const data = readInventory(join(directory, 'upstream.json'));
  const mappings = options.mapping ? [resolve(options.mapping)] :
    globSync(['mappings/*.tsv', 'cases/*.tsv', 'surfaces/*.tsv'], { cwd: directory }).sort().map(f => join(directory, f));
  const rows = [], caseRows = [];
  for (const file of mappings) {
    const kind = basename(dirname(file));
    const target = ['cases', 'surfaces'].includes(kind) ? caseRows : rows;
    target.push([relative(root, file), read(file), kind]);
  }
  const callables = new Set();
  const evidence = offline ? undefined : {
    callables,
    paths: publicPaths(JSON.parse(read(options.rustdoc ?? compilerOutput())), callables),
    ...passedTests(options['test-log'] ? read(options['test-log']) : cargo(['test', '--locked', '--all-features', '--lib', '--bins', '--tests', '--color', 'never'])),
  };
  const report = audit(data, rows, evidence, caseRows);
  if (options.json) writeFileSync(options.json, JSON.stringify(report, null, 2) + '\n');
  console.log('Pinned Applesauce ' + report.revision + (offline ? ' (inventory only, Rust evidence unchecked)' : ' (' + report.passed + ' Rust tests passed)'));
  console.log('| Package | Values | External | Members | Mapped | Rust tested | Paired | Rust tests | TS sites linked | Differences | Host gaps | Unmapped |');
  console.log('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|');
  for (const row of [...report.packages, report.total]) {
    const counts = [row.pkg, row.values, row.external, row.members, row.mapped, row.tested, row.paired, row.rustTests, row.linkedSites + '/' + row.cases, row.differences, row.hostGaps, row.unmapped];
    console.log('| ' + counts.join(' | ') + ' |');
  }
  const { total, testMeta } = report;
  console.log('The Rust tests column counts unique tests linked to runtime APIs. Paired counts Rust-tested items linked to TS source tests.');
  console.log('Host gaps are included in unmapped. This check does not execute Vitest or prove semantic equality.');
  console.log(`TS sites count each declaration once, including ${testMeta.parameterized} parameterized, ${testMeta.conditional.length} conditional, and ${testMeta.empty.length} empty.`);
  console.log(`Run types.mjs separately for ${testMeta.compilerProbes.length} compile-only rejection and the dedicated type-test suites.`);
  if (offline) console.log(`${report.unmappedSites.length} eligible sites lack a mapping. All Rust evidence remains unchecked.`);
  else console.log(`${total.unlinkedSites} eligible sites unlinked. ${report.typeOnlyLinks.length} sites link exclusively through type-only exports, ${report.caseLinks.length} through separate case mappings and ${report.surfaceChecks.length} through public API checks.`);
  for (const row of report.differences) console.log(`- ${row.site} (${row.status}) — ${row.reason}`);
  console.log(`Type-only exports are separate. ${total.typeMapped}/${total.types} mapped, ${total.typeChecked} public Rust types verified, ${total.typeTested} linked to passing tests.`);
  if (options.types) {
    console.log('\n| Package | Types | Mapped | Rust type verified | Rust tested | Unmapped | Untested |');
    console.log('|---|---:|---:|---:|---:|---:|---:|');
    for (const row of [...report.packages, total]) {
      console.log('| ' + [row.pkg, row.types, row.typeMapped, row.typeChecked, row.typeTested, row.typeUnmapped, row.typeUntested].join(' | ') + ' |');
    }
  }
  for (const message of report.errors) console.error(message);
  if (report.errors.length || options['deny-unmapped'] && total.unmapped ||
      options['deny-untested'] && total.untested || options['deny-unlinked-sites'] && total.unlinkedSites ||
      options['deny-unmapped-types'] && total.typeUnmapped ||
      options['deny-untested-types'] && total.typeUntested) process.exitCode = 1;
}
try { main(); } catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
