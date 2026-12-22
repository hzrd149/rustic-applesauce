import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { compilerArtifacts, dependencyDirectories } from '../cargo.mjs';
import { readInventory, revision, root, snapshot } from './pin.mjs';

const path = { type: 'string' };
const { values } = parseArgs({ options: {
  help: { type: 'boolean' }, project: { ...path, default: root }, rmeta: path, deps: { ...path, multiple: true }, json: path,
} });
if (values.help) {
  console.log(`node tools/parity/inventory/types.mjs [--project PATH] [--json FILE]
Checks an external consumer against cargo check --locked --all-features --lib.
Positive controls must compile. Every negative probe must fail at its own line
with the expected diagnostic. Use --rmeta FILE [--deps PATH]... to reuse
Rust metadata and its dependency directories. This does not execute TypeScript.`);
  process.exit(0);
}

const project = resolve(values.project);
const file = join(project, 'tests/parity/types/contracts.rs');
function markers() {
  const { typeTests, testMeta } = readInventory(snapshot);
  const required = Object.entries(typeTests).flatMap(([key, row]) => row.rejections.map(n => key + ':' + n));
  required.push(...testMeta.compilerProbes);
  const probes = new Map(), controls = [];
  const lines = readFileSync(file, 'utf8').split(/\r?\n/);
  lines.forEach((line, i) => {
    const control = line.trim().match(/^\/\/ control (\S+)$/);
    if (control) {
      assert(/^\s*(?:let|match|pub)\b/.test(lines[i + 1]), 'Missing positive control for ' + control[1]);
      controls.push({ line: i + 2, site: control[1] });
    }
    const marker = line.trim().match(/^\/\/ reject (\S+) (\S+) (\S+)$/);
    if (marker) probes.set(i + 2, { line: i + 2, codes: marker[1].split('|'), token: marker[2], site: marker[3] });
  });
  assert.deepEqual([...probes.values()].map(probe => probe.site).sort(), required.sort(), 'Incorrect set of rejection sites');
  const examples = [...Object.keys(typeTests), ...testMeta.typeAssertions];
  assert.deepEqual(controls.map(c => c.site).sort(), examples.sort(), 'Incorrect set of positive controls');
  return { probes, controls };
}

function metadata() {
  if (values.rmeta) return { rmeta: values.rmeta, dirs: [dirname(values.rmeta)] };
  const log = execFileSync('cargo', ['check', '--locked', '--all-features', '--lib', '--message-format=json-render-diagnostics'],
    { cwd: project, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'], maxBuffer: 64 << 20 });
  const artifacts = compilerArtifacts(log);
  const target = artifacts.find(row => row.target.name === 'rustic_applesauce');
  return {
    rmeta: target.filenames.find(f => f.endsWith('.rmeta')),
    dirs: dependencyDirectories(artifacts),
  };
}

function run(temp) {
  const { probes, controls } = markers();
  const { rmeta, dirs } = metadata();
  const args = ['--edition=2024', '--crate-type=lib', '--emit=metadata', '--extern', 'rustic_applesauce=' + resolve(rmeta),
    ...(values.deps ?? dirs).flatMap(dir => ['-L', 'dependency=' + resolve(dir)]), '-o', join(temp, 'probe.rmeta'), file];
  const options = { cwd: project, encoding: 'utf8', maxBuffer: 32 << 20 };
  const control = spawnSync('rustc', args, options);
  assert.equal(control.status, 0, 'Positive controls failed\n' + control.stderr);
  const rejected = spawnSync('rustc', [...args, '--cfg', 'rejections', '--error-format=json'], options);
  assert.equal(rejected.status, 1, 'Expected compile errors, got exit status ' + rejected.status);
  for (const line of rejected.stderr.trim().split('\n')) {
    const d = JSON.parse(line);
    if (d.level !== 'error' || d.message.startsWith('aborting due to ')) continue;
    const span = d.spans.find(s => s.is_primary && s.file_name === file);
    const probe = probes.get(span?.line_start);
    assert(probe && !probe.error && probe.codes.includes(d.code?.code), 'Unexpected error\n' + d.rendered);
    assert([d.message, ...d.spans.map(s => s.label)].join(' ').includes(probe.token), 'Wrong diagnostic\n' + d.rendered);
    probe.error = d.code.code;
  }
  const checks = [...probes.values()];
  const missing = checks.filter(p => !p.error).map(p => p.site);
  assert(!missing.length, 'Expected rejection for ' + missing.join(', '));
  if (values.json) writeFileSync(values.json, JSON.stringify({ revision, controls, checks }, null, 2) + '\n');
  console.log(controls.length + ' positive controls compiled and all ' + checks.length + ' expected type errors matched.');
}

const temp = mkdtempSync(join(tmpdir(), 'rustic-types-'));
try { run(temp); } finally { rmSync(temp, { recursive: true, force: true }); }
