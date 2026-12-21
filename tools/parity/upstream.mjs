import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, symlinkSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import ts from "typescript";
import { revision, upstreamFiles } from "./inventory/pin.mjs";

export function checkout(work) {
  const dir = join(work, "checkout");
  execFileSync("git", ["init", "-q", dir]);
  execFileSync("git", ["fetch", "-q", "--depth=1", "https://github.com/hzrd149/applesauce.git", revision], { cwd: dir });
  execFileSync("git", ["-c", "core.autocrlf=false", "checkout", "-q", revision, "--", "packages"], { cwd: dir });
  return dir;
}

// Compile a verified source tree in isolation. Leave the user's checkout and its
// installed packages untouched, even when it already contains a dist directory.
export function compile(work, packages, location = process.env.APPLESAUCE_ROOT) {
  const source = resolve(location ?? checkout(work));
  const files = upstreamFiles(source);
  const runtime = join(work, "runtime");
  symlinkSync(join(import.meta.dirname, "node_modules"), join(work, "node_modules"), "junction");
  for (const name of packages) {
    const prefix = "packages/" + name + "/";
    const target = join(runtime, "node_modules", "applesauce-" + name);
    mkdirSync(target, { recursive: true });
    copyFileSync(join(source, prefix, "package.json"), join(target, "package.json"));
    const inputs = [];
    for (const file of files) {
      if (!file.startsWith(prefix + "src/") || !file.endsWith(".ts") || /__tests__|\.test\.ts$/.test(file)) continue;
      const path = join(target, file.slice(prefix.length));
      mkdirSync(dirname(path), { recursive: true });
      copyFileSync(join(source, file), path);
      inputs.push(path);
    }
    const program = ts.createProgram(inputs, {
      module: ts.ModuleKind.NodeNext, target: ts.ScriptTarget.ES2022,
      rootDir: join(target, "src"), outDir: join(target, "dist"),
      noCheck: true, experimentalDecorators: true, emitDecoratorMetadata: true,
    });
    assert.equal(program.emit().emitSkipped, false);
  }
  return { source, runtime };
}
