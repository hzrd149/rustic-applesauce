import { createHash } from 'node:crypto';
import { globSync, readFileSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';

export const revision = '40060f5bc374c90fc6cba60fed01029f4f24b78a';
export const root = resolve(import.meta.dirname, '../../..');
export const directory = join(root, 'tests/parity/inventory');
export const snapshot = join(directory, 'upstream.json');
export const sourceHash = 'fc5dde77f7040022da8fa2253b1cfbba686f4c1708e27035ac1c7a9cb1fa7b3e';

export function readInventory(file) {
  const data = readFileSync(file, 'utf8');
  if (createHash('sha256').update(data).digest('hex') !== 'ba1b87b589a44164647d4284dbae179566eee291c669f834ef20c1a7b4447cf5') {
    throw Error('Inventory checksum changed. Verify with generate.mjs before updating the checksum.');
  }
  return JSON.parse(data);
}

// A git archive and a clean checkout have identical build inputs. Leave node_modules
// and generated output out of the digest, but include tests and package export maps.
export function upstreamFiles(cwd) {
  const inputs = ['package.json', 'tsconfig.json', 'src/**/*.ts', 'src/**/*.tsx', 'type-tests/**/*.ts'];
  const files = globSync(inputs.map(pattern => 'packages/*/' + pattern), { cwd })
    .map(file => file.split(sep).join('/')).sort();
  const hash = createHash('sha256');
  for (const file of files) hash.update(file + '\0').update(readFileSync(join(cwd, file))).update('\0');
  if (hash.digest('hex') !== sourceHash) throw Error('Expected unmodified Applesauce sources at ' + revision);
  return files;
}
