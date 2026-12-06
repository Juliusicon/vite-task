// Runs in each test file's worker: tells the reporter which process ran the
// file, so vp can give the file the accesses of that process and its children.
import { beforeAll } from 'vitest-units-vitest';

// Vitest requires the context argument to be destructured.
beforeAll(({}, file) => {
  file.meta.vpUnitPid = process.pid;
});
