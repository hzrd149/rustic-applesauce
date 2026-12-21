import assert from 'node:assert/strict';
import { readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { parseArgs } from 'node:util';
import { revision, snapshot, sourceHash, upstreamFiles } from './pin.mjs';

const { values } = parseArgs({ options: {
  upstream: { type: 'string', default: process.env.APPLESAUCE_ROOT },
  write: { type: 'string' }, help: { type: 'boolean' },
} });
if (!values.upstream || values.help) {
  console.log(`npm ci --ignore-scripts --prefix tools/parity
node tools/parity/inventory/generate.mjs --upstream PATH [--write FILE]
PATH or APPLESAUCE_ROOT must contain the packages/ tree from ${revision}.
By default compare the recorded inventory with a fresh compiler scan. Use --write FILE to save the result.`);
  process.exit(values.help ? 0 : 1);
}
const base = resolve(values.upstream);
const inputs = upstreamFiles(base);
const ts = createRequire(new URL('../package.json', import.meta.url))('typescript');
const deps = resolve(import.meta.dirname, '../node_modules');
const paths = {
  'nostr-tools/*': [join(deps, 'nostr-tools/lib/types/*.d.ts')],
  rxjs: [join(deps, 'rxjs/dist/types/index.d.ts')],
};
const files = [], entries = new Map(), packages = {}, api = {}, cases = {}, aliases = {};
const key = file => relative(base, file).split(sep).join('/')
  .replace(/^packages\/([^/]+)\/src\//, '$1/').replace(/\.tsx?$/, '');
const read = file => readFileSync(file, 'utf8');

// Expand Node export patterns over exactly the source files built by each package.
for (const path of inputs.filter(file => file.endsWith('/package.json'))) {
  const pkg = path.split('/')[1], dir = join(base, 'packages', pkg);
  const manifest = JSON.parse(read(join(base, path)));
  const config = ts.parseJsonConfigFileContent(JSON.parse(read(join(dir, 'tsconfig.json'))), ts.sys, dir);
  assert.equal(config.errors.length, 0, path);
  const sources = config.fileNames.filter(f => !f.endsWith('.d.ts'));
  files.push(...sources);
  const stats = packages[pkg] = { version: manifest.version, entrypoints: 0, bindings: 0 };
  const exports = Object.entries(manifest.exports);
  for (const [pattern, target] of exports) {
    if (!target) continue;
    const dest = target.import.replace('./dist/', '').replace(/\.js$/, '');
    assert.equal(target.types, './dist/' + dest + '.d.ts');
    const before = entries.size;
    for (const file of sources) {
      const stem = key(file).slice(pkg.length + 1);
      const prefix = dest.replace(/\*$/, '');
      if (dest.endsWith('*') ? !stem.startsWith(prefix) : stem !== dest) continue;
      const sub = pattern.replace('*', stem.slice(prefix.length));
      if (exports.some(([exclude, val]) => !val && sub.startsWith(exclude.replace(/\*$/, '')))) continue;
      const specifier = manifest.name + sub.slice(1);
      assert(!entries.has(specifier), specifier);
      entries.set(specifier, file);
      paths[specifier] = [file];
      stats.entrypoints++;
    }
    assert(entries.size > before, 'No source matches ' + manifest.name + pattern.slice(1));
  }
}

const program = ts.createProgram(files, {
  target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, jsx: ts.JsxEmit.ReactJSX,
  experimentalDecorators: true, baseUrl: base, types: [], paths, skipLibCheck: true,
});
assert.equal(program.getSyntacticDiagnostics().length, 0);
const checker = program.getTypeChecker();
const original = sym => sym.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(sym) : sym;
const fileOf = node => key(node.getSourceFile().fileName);
const local = node => node && !node.getSourceFile().isDeclarationFile && !fileOf(node).startsWith('../');
const identity = (node, name) => fileOf(node) + '#' + name;
const classes = new Map(), modules = new Set(entries.values()), bindings = new Map();
function add(node, category, name) {
  const row = api[fileOf(node)] ??= Object.create(null);
  (row[category] ??= new Set()).add(name);
}
for (const file of modules) {
  const mod = checker.getSymbolAtLocation(program.getSourceFile(file));
  const runtime = new Set(), types = new Set();
  bindings.set(file, { runtime, types });
  for (const symbol of checker.getExportsOfModule(mod)) {
    const target = original(symbol);
    const decl = target.valueDeclaration ?? target.declarations?.[0];
    const site = symbol.declarations[0];
    const typeOnly = !!checker.getTypeOnlyAliasDeclaration(symbol);
    const erased = typeOnly || (decl && !(target.flags & ts.SymbolFlags.Value));
    (erased ? types : runtime).add(symbol.name);
    if (!local(decl)) {
      // Only these optional peers re-export names without installed declarations.
      // Their pinned source uses explicit export type or ordinary named exports.
      if (!decl) assert(['react/hooks/use-observable', 'extra/kehto/services/dm/cordn'].includes(fileOf(site)));
      add(site, erased ? 'externalType' : 'external', symbol.name);
    } else if (ts.isSourceFile(decl)) {
      assert(modules.has(decl.fileName), 'Unvisited namespace ' + symbol.name);
    } else if (!(target.flags & ts.SymbolFlags.Value)) {
      add(decl, 'type', target.name);
    } else if (!typeOnly) {
      const init = decl.initializer;
      if (ts.isClassDeclaration(decl)) {
        add(decl, 'class', target.name);
        classes.set(identity(decl, target.name), target);
      } else if (ts.isFunctionDeclaration(decl) || init && (ts.isArrowFunction(init) || ts.isFunctionExpression(init))) {
        add(decl, 'function', target.name);
      } else if (init && ts.isIdentifier(init)) {
        const to = original(checker.getSymbolAtLocation(init));
        aliases[identity(decl, target.name)] = identity(to.valueDeclaration, to.name);
        add(decl, 'alias', target.name);
      } else {
        add(decl, ts.isEnumDeclaration(decl) ? 'enum' : 'constant', target.name);
      }
    }
  }
}
// Binding counts include alternate import paths. API rows above deduplicate by definition.
for (const file of entries.values()) {
  const mod = checker.getSymbolAtLocation(program.getSourceFile(file));
  packages[key(file).split('/')[0]].bindings += checker.getExportsOfModule(mod).length;
}

function visible(node) {
  const flags = ts.ModifierFlags.Private | ts.ModifierFlags.Protected;
  return !(ts.getCombinedModifierFlags(node) & flags) && !(node.name && ts.isPrivateIdentifier(node.name));
}
function member(owner, node, category) {
  if (!visible(node)) return;
  const name = ts.isConstructorDeclaration(node) ? 'constructor' : node.name.getText();
  const separator = ts.getCombinedModifierFlags(node) & ts.ModifierFlags.Static ? '::' : '.';
  add(node, category, owner + separator + name);
}
for (const target of classes.values()) {
  const decl = target.valueDeclaration;
  for (const node of decl.members) {
    if (ts.isConstructorDeclaration(node)) {
      member(target.name, node, 'constructor');
      for (const p of node.parameters) if (ts.isParameterPropertyDeclaration(p, node)) member(target.name, p, 'field');
    } else if (ts.isMethodDeclaration(node) || node.initializer && (ts.isArrowFunction(node.initializer) || ts.isFunctionExpression(node.initializer))) {
      member(target.name, node, 'method');
    } else {
      member(target.name, node, ts.isAccessor(node) ? 'accessor' : 'field');
    }
  }
  // An unexported base can still contribute public behavior to exported subclasses.
  for (const prop of checker.getDeclaredTypeOfSymbol(target).getProperties()) {
    const node = prop.valueDeclaration;
    if (!local(node) || !ts.isClassDeclaration(node.parent) || !visible(node)) continue;
    if (!classes.has(identity(node.parent, node.parent.name.text))) add(decl, 'inherited', target.name + '.' + prop.name);
  }
}
const classNames = new Set([...classes.values()].map(s => s.name));
for (const file of files) {
  for (const stmt of program.getSourceFile(file).statements) {
    if (!ts.isModuleDeclaration(stmt)) continue;
    for (const type of stmt.body.statements) if (ts.isInterfaceDeclaration(type) && classNames.has(type.name.text)) {
      for (const node of type.members) member(type.name.text, node, 'extension');
    }
  }
}

// Static Vitest call sites. Count a parameterized declaration once, regardless of case count.
const testMeta = {
  parameterized: 0, conditional: [], empty: [], compilerProbes: [], typeAssertions: [],
  exportSnapshots: 0, typeReexports: {},
};

// Compare the source snapshots with the compiler's runtime names. The core
// helpers and React hooks snapshots also contain erased TypeScript re-exports.
function checkSnapshot(source, id, callback) {
  const { statements } = callback.body;
  const expression = statements.find(ts.isExpressionStatement).expression;
  const arg = expression.arguments[0];
  const raw = ts.isArrayLiteralExpression(arg) ? arg.getText() : arg.text;
  const expected = JSON.parse(raw.replace(/,\s*\]/, ']'));
  const body = callback.body.getText();
  const alias = body.match(/Object\.keys\((\w+)\)/)[1];
  const imports = source.statements.find(s => s.importClause?.namedBindings?.name?.text === alias);
  let file;
  if (imports) file = resolve(base, dirname(source.fileName), imports.moduleSpecifier.text.replace(/\.js$/, '.ts'));
  else {
    // The wallet-connect compatibility entry point exports only types.
    const binding = statements.find(ts.isVariableStatement).declarationList.declarations[0];
    assert.equal(binding.name.text, alias);
    const call = binding.initializer.expression;
    assert.equal(call.expression.kind, ts.SyntaxKind.ImportKeyword);
    file = entries.get(call.arguments[0].text);
  }
  const { runtime, types } = bindings.get(file);
  const erased = expected.filter(name => types.has(name));
  if (erased.length) testMeta.typeReexports[id] = erased;
  const filter = body.match(/\.filter\(\(name\) => \/(.+?)\/\.test/);
  const names = filter ? [...runtime].filter(name => new RegExp(filter[1]).test(name)) : [...runtime];
  assert.deepEqual(names.sort(), expected.filter(name => !types.has(name)), id);
  for (const [, name] of body.matchAll(/\.not\.toContain\("([^"]+)"\)/g)) assert(!runtime.has(name), name);
  testMeta.exportSnapshots++;
}

for (const file of inputs.filter(path => /\.(test|spec)\.tsx?$/.test(path))) {
  const source = ts.createSourceFile(file, read(join(base, file)), ts.ScriptTarget.Latest, true);
  const name = key(join(base, file));
  const lines = cases[name] = [];
  // Two timeline suites also use a local object called test. Bind the Vitest
  // import to keep test.insert$.next(...) out of the list of declarations.
  const testNames = new Set();
  for (const stmt of source.statements) {
    if (!ts.isImportDeclaration(stmt) || stmt.moduleSpecifier.text !== 'vitest') continue;
    const bindings = stmt.importClause?.namedBindings;
    if (bindings && ts.isNamedImports(bindings)) {
      for (const spec of bindings.elements) {
        if (['it', 'test'].includes((spec.propertyName ?? spec.name).text)) testNames.add(spec.name.text);
      }
    }
  }
  function visit(node, each = false, conditional = false) {
    if (ts.isCallExpression(node) && !((ts.isCallExpression(node.parent) || ts.isPropertyAccessExpression(node.parent)) && node.parent.expression === node)) {
      const first = node.getFirstToken(source).text;
      if (first === 'describe' || testNames.has(first)) {
        const expr = node.expression.getText(source);
        each ||= /\.(each|for)\b/.test(expr);
        conditional ||= /\.(skipIf|runIf)\b/.test(expr);
      }
      if (testNames.has(first)) {
        const line = source.getLineAndCharacterOfPosition(node.getStart()).line + 1;
        const id = name + ':' + line;
        const callback = node.arguments.find(arg => ts.isArrowFunction(arg) || ts.isFunctionExpression(arg));
        assert(callback, 'Expected inline Vitest case ' + id);
        if (file.endsWith('/exports.test.ts')) checkSnapshot(source, id, callback);
        if (ts.isBlock(callback.body) && !callback.body.statements.length) testMeta.empty.push(id);
        const body = callback.body.getText();
        if (body.includes('expectTypeOf')) testMeta.typeAssertions.push(id);
        if (body.includes('@ts-expect-error') && node.arguments[0].getText().includes('at compile time')) {
          testMeta.compilerProbes.push(id);
        }
        if (conditional) testMeta.conditional.push(id);
        if (each) testMeta.parameterized++;
        lines.push(line);
      }
    }
    ts.forEachChild(node, child => visit(child, each, conditional));
  }
  visit(source);
  assert(lines.length && new Set(lines).size === lines.length, file);
}

// TypeScript's compile-only suites are outside src and do not declare Vitest cases.
const typeTests = {};
for (const file of inputs.filter(path => path.includes('/type-tests/'))) {
  const text = read(join(base, file));
  const source = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
  const sites = typeTests[file.slice('packages/'.length, -3)] = { assertions: [], satisfies: [], rejections: [] };
  text.split('\n').forEach((line, i) => {
    if (/^\s*\/\/\s*@ts-expect-error\b/.test(line)) sites.rejections.push(i + 2);
  });
  function visit(node) {
    if (ts.isCallExpression(node) && ts.isIdentifier(node.expression) && node.expression.text === 'expectTypeOf') {
      sites.assertions.push(source.getLineAndCharacterOfPosition(node.getStart()).line + 1);
    }
    if (ts.isSatisfiesExpression(node)) sites.satisfies.push(source.getLineAndCharacterOfPosition(node.getStart()).line + 1);
    ts.forEachChild(node, visit);
  }
  visit(source);
}

// One source file per line keeps the generated diff reviewable.
const ordered = obj => Object.keys(obj).sort().map(k => [k, obj[k]]);
const block = obj => '{\n' + ordered(obj).map(([k, v]) => '  ' + JSON.stringify(k) + ': ' + JSON.stringify(v)).join(',\n') + '\n}';
for (const [k, row] of Object.entries(api)) {
  api[k] = Object.fromEntries(ordered(row).map(([name, set]) => [name, [...set].sort()]));
}
const output = `{
"revision": "${revision}",
"sourceHash": "${sourceHash}",
"packages": ${block(packages)},
"aliases": ${block(aliases)},
"api": ${block(api)},
"testMeta": ${JSON.stringify(testMeta)},
"typeTests": ${block(typeTests)},
"cases": ${block(cases)}
}
`;
if (values.write) writeFileSync(values.write, output);
else assert(output === read(snapshot), 'Inventory mismatch. Review the diff before using --write.');
console.log('Pinned inventory covers', entries.size, 'import paths and', Object.keys(cases).length, 'test files.');
