import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { type RunnerDeps, runAction } from '../src/runner.ts';

function createHarness(inputs: Record<string, string>, initialState: Record<string, string> = {}) {
  const state = new Map<string, string>(Object.entries(initialState));
  const outputs = new Map<string, string>();
  const logs: string[] = [];
  const calls: Array<{ binary: string; args: string[]; env: Record<string, string> }> = [];
  let failedMessage: string | null = null;

  const deps: Partial<RunnerDeps> = {
    getInput: (name) => inputs[name] ?? '',
    getState: (name) => state.get(name) ?? '',
    saveState: (name, value) => {
      state.set(name, value);
    },
    setOutput: (name, value) => {
      outputs.set(name, value);
    },
    setFailed: (msg) => {
      failedMessage = msg;
    },
    info: (msg) => {
      logs.push(msg);
    },
    warning: (msg) => {
      logs.push(`WARN: ${msg}`);
    },
    resolveBinaryFn: async () => '/fake/actions-cache',
    execBinary: (binary, args, env) => {
      calls.push({ binary, args, env });
      if (args[0] === 'restore') {
        return JSON.stringify({
          backend: 'gcs:grpc',
          cacheHit: inputs.__mockExactHit === 'true',
          matchedKey: inputs.__mockMatchedKey ?? '',
          primaryKey: inputs.key,
          lookupOnly: inputs['lookup-only'] === 'true',
          layout: 'chunked',
          shards: 8,
          filesExtracted: 5,
          bytesExtracted: 1024,
          durationMs: 12,
        });
      }
      return JSON.stringify({
        backend: 'gcs:grpc',
        layout: inputs.layout || 'chunked',
        saved: true,
        key: inputs.key,
        shards: 8,
        filesArchived: 5,
        bytesWritten: 512,
        durationMs: 18,
      });
    },
  };

  return {
    deps,
    state,
    outputs,
    logs,
    calls,
    getFailed: () => failedMessage,
  };
}

describe('action runner lifecycle', () => {
  it('runs main restore and post save on miss when save=true', async () => {
    const h = createHarness({
      bucket: 'b',
      transport: 'grpc',
      key: 'linux-v2',
      'restore-keys': 'linux-',
      path: 'dist',
      save: 'true',
      __mockExactHit: 'false',
      __mockMatchedKey: 'linux-v1',
    });

    await runAction('gcs', 'main', h.deps);
    assert.equal(h.getFailed(), null);
    assert.equal(h.outputs.get('cache-hit'), 'false');
    assert.equal(h.outputs.get('cache-matched-key'), 'linux-v1');
    assert.equal(h.outputs.get('cache-restored'), 'true');
    assert.equal(h.state.get('should-save'), 'true');
    assert.equal(h.calls.length, 1);
    assert.equal(h.calls[0]?.args[0], 'restore');
    assert.ok(h.calls[0]?.args.includes('--concurrency=8'));

    // Run post save
    await runAction('gcs', 'post', h.deps);
    assert.equal(h.getFailed(), null);
    assert.equal(h.calls.length, 2);
    assert.equal(h.calls[1]?.args[0], 'save');
    assert.ok(h.calls[1]?.args.includes('--layout=auto'));
    assert.ok(h.calls[1]?.args.includes('--shards=8'));
    assert.ok(h.calls[1]?.args.includes('--concurrency=8'));
  });

  it('skips post save when conditional save=false (e.g. pull_request)', async () => {
    const h = createHarness({
      bucket: 'b',
      key: 'pr-key',
      path: 'dist',
      save: 'false',
      __mockExactHit: 'false',
    });

    await runAction('gcs', 'main', h.deps);
    assert.equal(h.state.get('should-save'), 'false');

    await runAction('gcs', 'post', h.deps);
    assert.equal(h.getFailed(), null);
    assert.equal(h.calls.length, 1); // Only restore ran; save was skipped!
  });

  it('skips post save on exact primary key hit unless force-save=true', async () => {
    const h = createHarness({
      bucket: 'b',
      key: 'exact-key',
      path: 'dist',
      save: 'true',
      __mockExactHit: 'true',
      __mockMatchedKey: 'exact-key',
    });

    await runAction('gcs', 'main', h.deps);
    assert.equal(h.outputs.get('cache-hit'), 'true');

    await runAction('gcs', 'post', h.deps);
    assert.equal(h.calls.length, 1);

    // Now verify force-save overrides the skip
    const hForce = createHarness(
      {
        bucket: 'b',
        key: 'exact-key',
        path: 'dist',
        save: 'true',
        'force-save': 'true',
      },
      {
        'should-save': 'true',
        'cache-hit': 'true',
        'binary-path': '/fake/actions-cache',
      },
    );
    await runAction('gcs', 'post', hForce.deps);
    assert.equal(hForce.calls.length, 1);
    assert.ok(hForce.calls[0]?.args.includes('--force=true'));
  });

  it('supports standalone restore and standalone save sub-actions', async () => {
    const hRestore = createHarness({
      directory: '/mnt/cache',
      key: 'k1',
      __mockExactHit: 'false',
    });
    await runAction('local', 'restore', hRestore.deps);
    assert.equal(hRestore.getFailed(), null);
    assert.equal(hRestore.outputs.get('cache-restored'), 'false');
    assert.equal(hRestore.state.size, 0);

    const hSaveSkipped = createHarness({
      directory: '/mnt/cache',
      key: 'k1',
      path: 'build',
      save: 'false',
    });
    await runAction('local', 'save', hSaveSkipped.deps);
    assert.equal(hSaveSkipped.outputs.get('cache-saved'), 'false');
    assert.equal(hSaveSkipped.calls.length, 0);

    const hSave = createHarness({
      directory: '/mnt/cache',
      key: 'k1',
      path: 'build',
      save: 'true',
    });
    await runAction('local', 'save', hSave.deps);
    assert.equal(hSave.outputs.get('cache-saved'), 'true');
    assert.equal(hSave.calls.length, 1);
  });

  it('passes lookup-only and fail-on-cache-miss flags and reports errors via setFailed', async () => {
    const h = createHarness({
      bucket: 'b',
      key: 'k-lookup',
      'lookup-only': 'true',
      'fail-on-cache-miss': 'true',
      __mockExactHit: 'false',
    });

    await runAction('gcs', 'main', h.deps);
    assert.equal(h.getFailed(), null);
    assert.equal(h.state.get('should-save'), 'false');
    assert.ok(h.calls[0]?.args.includes('--lookup-only=true'));
    assert.ok(h.calls[0]?.args.includes('--fail-on-miss=true'));

    // Validation error is surfaced through setFailed instead of unhandled rejection
    const hErr = createHarness({ key: 'missing-bucket' });
    await runAction('s3', 'restore', hErr.deps);
    assert.match(hErr.getFailed() ?? '', /bucket/);
  });

  it('forwards only-accessed and auto-captured restore timestamp from main to post', async () => {
    const h = createHarness({
      bucket: 'b',
      key: 'deps-v2',
      'restore-keys': 'deps-',
      path: 'deps',
      save: 'true',
      'only-accessed': 'true',
      __mockExactHit: 'false',
      __mockMatchedKey: 'deps-v1',
    });

    await runAction('gcs', 'main', h.deps);
    const ts = h.outputs.get('cache-restore-timestamp') ?? '';
    assert.ok(ts.length > 0);
    assert.equal(h.state.get('cache-restored-at'), ts);

    await runAction('gcs', 'post', h.deps);
    assert.equal(h.calls.length, 2);
    assert.ok(h.calls[1]?.args.includes('--only-accessed=true'));
    assert.ok(h.calls[1]?.args.includes(`--accessed-since=${ts}`));
  });
});
