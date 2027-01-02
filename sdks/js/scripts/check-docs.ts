#!/usr/bin/env bun
/**
 * Extracts fenced TypeScript/JavaScript code blocks from sdks/js/README.md
 * and sdks/js/docs/*.md, typechecks them against the local build in dist/,
 * and executes self-contained snippets offline in Bun.
 *
 * Supported fence metadata tags (after the language identifier):
 *   - no-check : skip both typechecking and execution (only for pseudo-syntax)
 *   - no-run   : typecheck with tsc --noEmit, but skip runtime execution
 *                (e.g. snippets requiring external packages like express/winston/pino)
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

interface Snippet {
  index: number;
  sourceFile: string; // relative to sdks/js, e.g. "docs/instrumentation.md"
  absSourceFile: string;
  startLine: number; // 1-based line number of first code line inside fence
  fenceLine: number; // 1-based line number of opening ``` fence
  lang: string;
  code: string;
  noCheck: boolean;
  noRun: boolean;
  tempFile?: string;
}

const SDK_DIR = path.resolve(import.meta.dir, '..');
const DIST_DIR = path.join(SDK_DIR, 'dist');
const SUPPORTED_LANGS = new Set(['ts', 'typescript', 'js', 'javascript']);

function collectMarkdownFiles(): string[] {
  const files: string[] = [];
  const readme = path.join(SDK_DIR, 'README.md');
  if (fs.existsSync(readme)) {
    files.push(readme);
  }
  const docsDir = path.join(SDK_DIR, 'docs');
  if (fs.existsSync(docsDir)) {
    const entries = fs.readdirSync(docsDir).filter((f) => f.endsWith('.md')).sort();
    for (const entry of entries) {
      files.push(path.join(docsDir, entry));
    }
  }
  return files;
}

function extractSnippets(files: string[]): Snippet[] {
  const snippets: Snippet[] = [];
  let index = 0;

  for (const absPath of files) {
    const relPath = path.relative(SDK_DIR, absPath).split(path.sep).join('/');
    const content = fs.readFileSync(absPath, 'utf8');
    const lines = content.split(/\r?\n/);

    let inFence = false;
    let fenceChar = '`';
    let fenceLen = 0;
    let lang = '';
    let flags: string[] = [];
    let fenceLine = 0;
    let codeLines: string[] = [];

    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      if (!inFence) {
        const openMatch = line.match(/^\s*(`{3,}|~{3,})\s*([^\s`~]+)?(.*)$/);
        if (openMatch) {
          inFence = true;
          fenceChar = openMatch[1][0];
          fenceLen = openMatch[1].length;
          lang = (openMatch[2] || '').toLowerCase();
          flags = (openMatch[3] || '')
            .trim()
            .split(/\s+/)
            .filter(Boolean)
            .map((t) => t.toLowerCase());
          fenceLine = i + 1;
          codeLines = [];
        }
      } else {
        const closeRe = new RegExp(`^\\s*${fenceChar === '`' ? '`' : '~'}{${fenceLen},}\\s*$`);
        if (closeRe.test(line)) {
          inFence = false;
          if (SUPPORTED_LANGS.has(lang)) {
            index += 1;
            snippets.push({
              index,
              sourceFile: relPath,
              absSourceFile: absPath,
              fenceLine,
              startLine: fenceLine + 1,
              lang,
              code: codeLines.join('\n'),
              noCheck: flags.includes('no-check'),
              noRun: flags.includes('no-run'),
            });
          }
          codeLines = [];
        } else {
          codeLines.push(line);
        }
      }
    }
  }

  return snippets;
}

function rewriteImports(code: string, fromDir: string): string {
  const relToDist = (subpath: string): string => {
    const target = path.join(DIST_DIR, subpath);
    let rel = path.relative(fromDir, target).split(path.sep).join('/');
    if (!rel.startsWith('.')) rel = `./${rel}`;
    return rel;
  };

  return code
    .replace(
      /(['"])@astraive\/loza\/middleware\/([a-z0-9_-]+)\1/g,
      (_m, quote, name) => `${quote}${relToDist(`middleware/${name}.js`)}${quote}`,
    )
    .replace(
      /(['"])@astraive\/loza\1/g,
      (_m, quote) => `${quote}${relToDist('index.js')}${quote}`,
    )
    .replace(
      /(['"])\.\.\/src(?:\/index(?:\.ts)?)?\1/g,
      (_m, quote) => `${quote}${relToDist('index.js')}${quote}`,
    );
}

function ensureModuleIsolation(code: string): string {
  // Append `export {};` on a trailing line when a snippet has no import/export
  // so TypeScript treats every snippet as an isolated ES module (allowing
  // top-level await and avoiding cross-file global variable collisions) without
  // shifting any existing line numbers.
  if (/^\s*(?:import|export)\b/m.test(code)) {
    return `${code}\n`;
  }
  return `${code}\nexport {};\n`;
}

function writeAmbientDeclarations(tmpDir: string): string {
  // Minimal ambient declarations ONLY for optional external third-party packages
  // referenced in integration/middleware snippets so tsc still typechecks every
  // @astraive/loza import and call inside those blocks.
  const dtsPath = path.join(tmpDir, 'external-stubs.d.ts');
  const dts = `
declare module 'express' {
  export interface Request {
    method: string;
    path: string;
    url: string;
    ip?: string;
    params: Record<string, string>;
    headers: Record<string, string | string[] | undefined>;
    route?: { path?: string };
  }
  export interface Response {
    statusCode: number;
    json(body: unknown): this;
    send(body?: unknown): this;
    end(chunk?: unknown): this;
    status(code: number): this;
  }
  export type NextFunction = (err?: unknown) => void;
  export type RequestHandler = (req: Request, res: Response, next: NextFunction) => unknown;
  export interface ExpressApp {
    use(...handlers: Array<string | RequestHandler | ((...args: any[]) => unknown)>): this;
    get(path: string, ...handlers: RequestHandler[]): this;
    post(path: string, ...handlers: RequestHandler[]): this;
    listen(port: number, cb?: () => void): unknown;
  }
  export default function express(): ExpressApp;
}

declare module 'winston' {
  const winston: {
    transports: {
      Console: new (opts?: Record<string, unknown>) => unknown;
    };
  };
  export default winston;
}

declare module 'pino' {
  export default function pino(opts?: Record<string, unknown>): unknown;
}
`;
  fs.writeFileSync(dtsPath, dts.trimStart(), 'utf8');
  return dtsPath;
}

function writeOfflinePreload(tmpDir: string): string {
  // Blocks all live network traffic during doc snippet execution by stubbing
  // globalThis.fetch, node:http.request, and node:https.request to return a
  // synthetic collector 200 OK acknowledgement.
  const preloadPath = path.join(tmpDir, 'offline-preload.ts');
  const preload = `
import { EventEmitter } from 'node:events';
import http from 'node:http';
import https from 'node:https';

const ackBody = JSON.stringify({
  request_id: 'docs-check-offline',
  status: 'accepted',
  accepted: 1,
  rejected: 0,
  invalid: 0,
  quarantined: 0,
  acks: [],
  errors: [],
});

globalThis.fetch = (async () => {
  return new Response(ackBody, {
    status: 200,
    headers: { 'content-type': 'application/json' },
  });
}) as typeof fetch;

function fakeRequest(_options: unknown, callback?: (res: any) => void) {
  const req = new EventEmitter() as any;
  req.write = () => true;
  req.destroy = () => req;
  req.end = () => {
    const res = new EventEmitter() as any;
    res.statusCode = 200;
    res.headers = { 'content-type': 'application/json' };
    queueMicrotask(() => {
      if (typeof callback === 'function') {
        callback(res);
      }
      res.emit('data', Buffer.from(ackBody, 'utf8'));
      res.emit('end');
    });
    return req;
  };
  return req;
}

(http as any).request = fakeRequest;
(https as any).request = fakeRequest;

// Unref background flush timers so snippets that do not call shutdown()
// do not keep the Bun event loop alive for 5s waiting on idle HTTPBatchSink timers.
const origSetTimeout = globalThis.setTimeout;
(globalThis as any).setTimeout = ((fn: (...args: any[]) => void, ms?: number, ...args: any[]) => {
  const handle = origSetTimeout(fn, ms, ...args);
  if (typeof ms === 'number' && ms >= 1000 && handle && typeof (handle as any).unref === 'function') {
    (handle as any).unref();
  }
  return handle;
}) as typeof setTimeout;
`;
  fs.writeFileSync(preloadPath, preload.trimStart(), 'utf8');
  return preloadPath;
}

function formatTscOutput(rawOutput: string, fileMap: Map<string, Snippet>): string {
  const lines = rawOutput.split(/\r?\n/);
  const mapped: string[] = [];

  for (const line of lines) {
    // Match both "path(line,col): ..." and "path:line:col - ..."
    const m1 = line.match(/^(.+?)\((\d+),(\d+)\):\s*(.*)$/);
    const m2 = !m1 ? line.match(/^(.+?):(\d+):(\d+)\s*-\s*(.*)$/) : null;
    const m = m1 || m2;

    if (m) {
      const filePath = path.resolve(m[1]);
      const genLine = Number(m[2]);
      const col = m[3];
      const msg = m[4];
      const snippet = fileMap.get(filePath);
      if (snippet) {
        const origLine = snippet.startLine + genLine - 1;
        mapped.push(`${snippet.sourceFile}:${origLine}:${col} - ${msg}`);
        continue;
      }
    }
    if (line.trim().length > 0) {
      mapped.push(line);
    }
  }

  return mapped.join('\n');
}

async function main(): Promise<void> {
  const startedAt = performance.now();

  if (!fs.existsSync(path.join(DIST_DIR, 'index.js')) || !fs.existsSync(path.join(DIST_DIR, 'index.d.ts'))) {
    console.error('Error: sdks/js/dist build not found. Run `bun run build` before `bun run docs:check`.');
    process.exit(1);
  }

  const mdFiles = collectMarkdownFiles();
  const snippets = extractSnippets(mdFiles);

  if (snippets.length === 0) {
    console.error('Error: No TypeScript/JavaScript code blocks found in sdks/js/README.md or sdks/js/docs/*.md.');
    process.exit(1);
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'loza-js-docs-check-'));
  try {
    const dtsPath = writeAmbientDeclarations(tmpDir);
    const preloadPath = writeOfflinePreload(tmpDir);

    const checkSnippets = snippets.filter((s) => !s.noCheck);
    const fileMap = new Map<string, Snippet>();
    const snippetFiles: string[] = [];

    for (const snippet of checkSnippets) {
      const safeName = snippet.sourceFile.replace(/[^a-zA-Z0-9_-]+/g, '_');
      const ext = snippet.lang === 'js' || snippet.lang === 'javascript' ? 'ts' : 'ts';
      const fileName = `${String(snippet.index).padStart(3, '0')}_${safeName}_L${snippet.fenceLine}.${ext}`;
      const absTempFile = path.join(tmpDir, fileName);
      const rewritten = ensureModuleIsolation(rewriteImports(snippet.code, tmpDir));
      fs.writeFileSync(absTempFile, rewritten, 'utf8');
      snippet.tempFile = absTempFile;
      fileMap.set(path.resolve(absTempFile), snippet);
      snippetFiles.push(absTempFile);
    }

    const tsconfigPath = path.join(tmpDir, 'tsconfig.json');
    const tsconfig = {
      compilerOptions: {
        target: 'ES2022',
        module: 'ESNext',
        moduleResolution: 'Bundler',
        lib: ['ES2022', 'DOM'],
        typeRoots: [path.join(SDK_DIR, 'node_modules', '@types')],
        types: ['node'],
        strict: true,
        esModuleInterop: true,
        skipLibCheck: true,
        noEmit: true,
        allowJs: true,
        paths: {
          vitest: [path.join(SDK_DIR, 'node_modules', 'vitest', 'dist', 'index.d.ts')],
        },
      },
      files: [dtsPath, ...snippetFiles],
    };
    fs.writeFileSync(tsconfigPath, JSON.stringify(tsconfig, null, 2), 'utf8');

    // 1. Typecheck all extracted snippets in a single tsc --noEmit pass.
    const tscBin = path.join(SDK_DIR, 'node_modules', '.bin', 'tsc');
    const tscProc = Bun.spawnSync([tscBin, '--noEmit', '--pretty', 'false', '-p', tsconfigPath], {
      cwd: SDK_DIR,
      stdout: 'pipe',
      stderr: 'pipe',
    });

    if (tscProc.exitCode !== 0) {
      const stdout = new TextDecoder().decode(tscProc.stdout);
      const stderr = new TextDecoder().decode(tscProc.stderr);
      const combined = [stdout, stderr].filter(Boolean).join('\n');
      console.error('Typecheck failed for JS SDK markdown snippets:\n');
      console.error(formatTscOutput(combined, fileMap));
      process.exit(1);
    }

    // 2. Execute all runnable snippets offline in Bun with bounded concurrency.
    const runSnippets = checkSnippets.filter((s) => !s.noRun);
    const runFailures: Array<{ snippet: Snippet; output: string; exitCode: number }> = [];
    const CONCURRENCY = 8;
    const childEnv = {
      ...process.env,
      LOZA_API_KEY: process.env.LOZA_API_KEY || 'lz_test_local_docs_check_key',
    };

    for (let i = 0; i < runSnippets.length; i += CONCURRENCY) {
      const batch = runSnippets.slice(i, i + CONCURRENCY);
      const results = await Promise.all(
        batch.map(async (snippet) => {
          if (!snippet.tempFile) return null;
          const proc = Bun.spawn([process.execPath, '--preload', preloadPath, snippet.tempFile], {
            cwd: SDK_DIR,
            env: childEnv,
            stdout: 'pipe',
            stderr: 'pipe',
          });
          const [exitCode, stdout, stderr] = await Promise.all([
            proc.exited,
            new Response(proc.stdout).text(),
            new Response(proc.stderr).text(),
          ]);
          if (exitCode !== 0) {
            return {
              snippet,
              output: [stdout, stderr].filter(Boolean).join('\n').trim(),
              exitCode,
            };
          }
          return null;
        }),
      );
      for (const r of results) {
        if (r) runFailures.push(r);
      }
    }

    if (runFailures.length > 0) {
      console.error('Runtime smoke test failed for JS SDK markdown snippets:\n');
      for (const failure of runFailures) {
        console.error(
          `- ${failure.snippet.sourceFile}:${failure.snippet.fenceLine} (exit ${failure.exitCode}):\n${failure.output}\n`,
        );
      }
      process.exit(1);
    }

    const elapsedSec = ((performance.now() - startedAt) / 1000).toFixed(2);
    const skippedCheck = snippets.length - checkSnippets.length;
    const skippedRun = checkSnippets.length - runSnippets.length;
    console.log(
      `OK: ${mdFiles.length} markdown files, ${checkSnippets.length} snippets typechecked, ` +
        `${runSnippets.length} snippets executed (${skippedRun} no-run, ${skippedCheck} no-check) in ${elapsedSec}s.`,
    );
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

await main();
