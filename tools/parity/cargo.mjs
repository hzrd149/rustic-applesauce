import { dirname } from 'node:path';

export function compilerArtifacts(log) {
  return log.trim().split('\n').map(line => JSON.parse(line))
    .filter(row => row.reason === 'compiler-artifact');
}

// Cargo may place every dependency in a separate output directory. Ask rustc
// to search all of them, including transitive dependencies and proc macros.
export function dependencyDirectories(artifacts) {
  return [...new Set(artifacts.flatMap(row => row.filenames).map(dirname))];
}
