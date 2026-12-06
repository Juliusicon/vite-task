// Per-test-file caching for Vitest under `vp run` with `cache.units`.
//
// `withUnits(config)` changes nothing outside such a run. Inside one, vp
// names a units file (VP_RUN_UNITS_FILE): Vitest skips the test files whose
// cached result still holds and runs the rest in one process, each file in a
// fresh forked worker, and reports every file back with its status, the
// worker's pid and the modules the file loaded.
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const SETUP_FILE = fileURLToPath(new URL('./setup.mjs', import.meta.url));

/** Escape a path for use as a glob, so a file name with `[id]` matches only itself. */
function escapeGlob(path) {
  return path.replace(/[*?[\]{}()!+@\\]/g, '\\$&');
}

/**
 * @template {import('vitest/config').ViteUserConfig} T
 * @param {T} config
 * @returns {T}
 */
export function withUnits(config) {
  const unitsFile = process.env.VP_RUN_UNITS_FILE;
  if (unitsFile === undefined) return config;
  /** @type {{ skip: string[], run: string[] }} */
  const units = JSON.parse(readFileSync(unitsFile, 'utf8'));
  const test = config.test ?? {};
  const root = resolve(test.root ?? config.root ?? process.cwd());
  const skip = units.skip.map((file) => escapeGlob(relative(root, file).split('\\').join('/')));
  // The setup file lives outside the project, where `vitest` doesn't resolve;
  // it imports the project's own copy, the one its tests share.
  const vitestPackage = createRequire(join(root, 'package.json')).resolve('vitest/package.json');
  const alias = { find: /^vitest-units-vitest$/, replacement: join(dirname(vitestPackage), 'dist', 'index.js') };
  return {
    ...config,
    resolve: { ...config.resolve, alias: [...aliases(config.resolve?.alias), alias] },
    test: {
      ...test,
      // A fresh process per file: its accesses are that file's alone.
      pool: 'forks',
      isolate: true,
      // Makes the workers send each file's loaded modules to the main process.
      cache: true,
      experimental: { ...test.experimental, recordDependencies: true },
      exclude: [...(test.exclude ?? []), ...skip],
      setupFiles: [...toArray(test.setupFiles), SETUP_FILE],
      reporters: [...(test.reporters === undefined ? ['default'] : toArray(test.reporters)), new UnitsReporter()],
    },
  };
}

function aliases(alias) {
  if (alias === undefined) return [];
  if (Array.isArray(alias)) return alias;
  return Object.entries(alias).map(([find, replacement]) => ({ find, replacement }));
}

function toArray(value) {
  return value === undefined ? [] : Array.isArray(value) ? value : [value];
}

class UnitsReporter {
  /** Absolute module id -> files it loaded, as Vitest's dependency recorder resolves them. */
  modules = new Map();

  onInit(vitest) {
    this.vitest = vitest;
    // An include of plain file names is the test list already: preset it, so
    // Vitest doesn't walk the folders. A walk is a listing every file counts
    // on, and a new file in any of them would rerun every test file.
    for (const project of vitest.projects) {
      const include = project.config.include;
      if (include.length > 0 && include.every((file) => !/[*?[\]{}()!]/.test(file))) {
        project.testFilesList = include.map((file) => resolve(project.config.dir ?? project.config.root, file));
      }
    }
    // Vitest 5 hands every test file's loaded modules to this recorder; it is
    // the same list `experimental.recordDependencies` stores, with the files
    // plugins watch for them. It is internal: if a Vitest update removes it,
    // fail loudly, since a file without its module list could miss a module
    // the main process already read for another file.
    const recorder = vitest.cache?._dependencies;
    if (typeof recorder?.record !== 'function' || typeof recorder.resolveFiles !== 'function') {
      throw new Error('vitest-units: vitest.cache._dependencies.record is gone, adapt to this Vitest version');
    }
    const record = recorder.record.bind(recorder);
    recorder.record = (project, filepath, dependencies) => {
      this.modules.set(filepath, recorder.resolveFiles(project, dependencies));
      record(project, filepath, dependencies);
    };
  }

  onTestRunEnd(testModules, unhandledErrors, reason) {
    // An error outside any test file, or a cut-short run: no file's result is
    // trustworthy, so none is reported and vp stores nothing.
    if (unhandledErrors.length > 0 || reason === 'interrupted') return;
    const client = loadClient();
    for (const testModule of testModules) {
      const state = testModule.state();
      if (state === 'pending' || state === 'queued') continue;
      const tests = [...testModule.children.allTests()];
      const flaky = tests.some((t) => t.diagnostic()?.flaky === true);
      const status = state === 'failed' ? 'failed' : flaky ? 'flaky' : 'passed';
      const file = resolve(testModule.moduleId);
      const name = relative(this.vitest.config.root, file).split('\\').join('/');
      const mark = status === 'failed' ? '×' : '✓';
      const output = `${mark} ${name} (${tests.length} tests) [cached]\n`;
      const pid = testModule.task.meta?.vpUnitPid ?? 0;
      const modules = this.modules.get(testModule.moduleId);
      // Without its module list vp cannot know what the file depends on: do
      // not report it green, so vp does not store it.
      if (modules === undefined && status !== 'failed') continue;
      client.reportUnit(file, pid, status, (modules ?? []).map((m) => resolve(m)), output);
    }
  }
}

function loadClient() {
  const path = process.env.VP_RUN_NODE_CLIENT_PATH;
  if (path === undefined) throw new Error('vitest-units: VP_RUN_NODE_CLIENT_PATH fehlt, kein vp-run-Lauf');
  return createRequire(import.meta.url)(path).load();
}
