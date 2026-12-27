// Builds the browser client into single files, without dependencies:
//   dist/dxsocket.mjs  ES module:   import { io } from './dxsocket.mjs'
//   dist/dxsocket.js   classic script: <script src="dxsocket.js"></script> → window.dxsocket.io()
//
// The client modules (src/client, src/shared) are concatenated in dependency order with their
// import/export statements removed. This works because they follow simple rules, which the
// build checks: static relative imports only, no renaming (`as`), no name clashes between the
// top-level declarations of different modules.
//
//   node scripts/build.js [outDir]

import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ENTRY = join(root, 'src/client/index.js');
/** Public API of the bundle (named exports of src/client/index.js). */
const API = ['io', 'Socket', 'RemoteError', 'TimeoutError', 'SessionLostError'];

const IMPORT_RE = /^import\s*\{([^}]*)\}\s*from\s*'([^']+)';?[ \t]*\r?\n/gm;
const REEXPORT_RE = /^export\s*\{([^}]*)\}\s*from\s*'([^']+)';?[ \t]*\r?\n/gm;
const EXPORT_LIST_RE = /^export\s*\{[^}]*\};?[ \t]*\r?\n/gm;
const EXPORT_DEFAULT_RE = /^export\s+default\s+[A-Za-z_$][\w$]*;?[ \t]*\r?\n/gm;
const EXPORT_DECL_RE = /^export\s+(?=(?:async\s+)?(?:function|class|const|let)\b)/gm;
const DECL_RE = /^(?:async\s+)?(?:function\*?|class|const|let|var)\s+([A-Za-z_$][\w$]*)/gm;

/**
 * Loads a module and, first, its dependencies.
 * @param {string} file
 * @param {Map<string, string>} done file → transformed source, in dependency order
 */
async function load(file, done, stack = []) {
  if (done.has(file)) return;
  if (stack.includes(file)) throw new Error(`import cycle: ${[...stack, file].join(' → ')}`);
  let src = (await readFile(file, 'utf8')).replace(/\r\n/g, '\n');
  const deps = [];
  for (const re of [IMPORT_RE, REEXPORT_RE]) {
    for (const m of src.matchAll(re)) {
      if (/\bas\b/.test(m[1])) throw new Error(`${relative(root, file)}: renamed imports are not supported`);
      if (!m[2].startsWith('.')) throw new Error(`${relative(root, file)}: only relative imports: ${m[2]}`);
      deps.push(resolve(dirname(file), m[2]));
    }
  }
  for (const dep of deps) await load(dep, done, [...stack, file]);
  src = src
    .replace(IMPORT_RE, '')
    .replace(REEXPORT_RE, '')
    .replace(EXPORT_LIST_RE, '')
    .replace(EXPORT_DEFAULT_RE, '')
    .replace(EXPORT_DECL_RE, '');
  const left = src.match(/^\s*(import|export)\b.*$/m);
  if (left) throw new Error(`${relative(root, file)}: unsupported statement: ${left[0].trim()}`);
  done.set(file, src);
}

/**
 * @param {string} [outDir]
 * @returns {Promise<{ esm: string, iife: string }>} paths of the written files
 */
export async function build(outDir = join(root, 'dist')) {
  const modules = new Map();
  await load(ENTRY, modules);

  // top-level names must be unique across modules
  const owner = new Map();
  for (const [file, src] of modules) {
    for (const m of src.matchAll(DECL_RE)) {
      const prev = owner.get(m[1]);
      if (prev) throw new Error(`"${m[1]}" is declared in ${relative(root, prev)} and ${relative(root, file)}`);
      owner.set(m[1], file);
    }
  }
  for (const name of API) if (!owner.has(name)) throw new Error(`export "${name}" not found`);

  const { version } = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  const banner = `/*! dxsocket client v${version} | MIT License | https://www.npmjs.com/package/dxsocket */\n`;
  const body = [...modules].map(([file, src]) => `// ${relative(root, file).replace(/\\/g, '/')}\n${src.trim()}\n`).join('\n');

  const esm = `${banner}${body}\nexport { ${API.join(', ')} };\nexport default io;\n`;
  const iife = `${banner}var dxsocket = (function () {\n'use strict';\n\n${body}\nreturn { ${API.join(', ')} };\n})();\n`;

  await mkdir(outDir, { recursive: true });
  const paths = { esm: join(outDir, 'dxsocket.mjs'), iife: join(outDir, 'dxsocket.js') };
  await writeFile(paths.esm, esm);
  await writeFile(paths.iife, iife);
  return paths;
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const out = process.argv[2] ? resolve(process.argv[2]) : undefined;
  const paths = await build(out);
  for (const p of Object.values(paths)) {
    const size = (await readFile(p)).length;
    console.log(`${relative(process.cwd(), p)}  ${(size / 1024).toFixed(1)} KB`);
  }
}
