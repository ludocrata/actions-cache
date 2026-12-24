import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  parseActionConfig,
  parseBoolean,
  parseMultiline,
  parsePositiveInt,
} from '../src/inputs.ts';

function makeGetter(values: Record<string, string>) {
  return (name: string): string => values[name] ?? '';
}

describe('inputs parsing', () => {
  it('parses multiline values ignoring blanks and comments', () => {
    const out = parseMultiline('\n  # comment\n  node_modules \n~/.npm\n\n!*.log\n');
    assert.deepEqual(out, ['node_modules', '~/.npm', '!*.log']);
  });

  it('parses booleans with defaults and rejects invalid values', () => {
    assert.equal(parseBoolean('', true), true);
    assert.equal(parseBoolean('', false), false);
    assert.equal(parseBoolean('true', false), true);
    assert.equal(parseBoolean('FALSE', true), false);
    assert.equal(parseBoolean('1', false), true);
    assert.equal(parseBoolean('0', true), false);
    assert.throws(() => parseBoolean('maybe', false), /Invalid boolean/);

    assert.equal(parsePositiveInt('', 8, 'shards'), 8);
    assert.equal(parsePositiveInt('16', 8, 'shards'), 16);
    assert.throws(() => parsePositiveInt('0', 8, 'shards'), /positive integer/);
    assert.throws(() => parsePositiveInt('abc', 8, 'shards'), /Invalid integer/);
  });

  it('parses GCS inputs and routes credentials-json via secretEnv', () => {
    const cfg = parseActionConfig(
      'gcs',
      makeGetter({
        bucket: 'my-bucket',
        prefix: 'ci/go',
        transport: 'grpc',
        'credentials-json': '{"type":"service_account"}',
        'chunk-size': '8388608',
        key: 'linux-go-v1',
        path: '~/.cache/go-build\n~/go/pkg/mod',
        'restore-keys': 'linux-go-\nlinux-',
        layout: 'files',
        shards: '12',
        concurrency: '6',
        save: 'false',
      }),
      true,
    );

    assert.equal(cfg.backend, 'gcs');
    assert.equal(cfg.save, false);
    assert.equal(cfg.layout, 'files');
    assert.equal(cfg.shards, 12);
    assert.equal(cfg.concurrency, 6);
    assert.deepEqual(cfg.paths, ['~/.cache/go-build', '~/go/pkg/mod']);
    assert.deepEqual(cfg.restoreKeys, ['linux-go-', 'linux-']);
    assert.ok(cfg.backendArgs.includes('--gcs-bucket=my-bucket'));
    assert.ok(cfg.backendArgs.includes('--gcs-transport=grpc'));
    assert.ok(cfg.backendArgs.includes('--prefix=ci/go'));
    assert.ok(cfg.backendArgs.includes('--gcs-chunk-size=8388608'));
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_GCS_CREDENTIALS_JSON, '{"type":"service_account"}');
    assert.ok(!cfg.backendArgs.some((a) => a.includes('service_account')));
  });

  it('parses S3 inputs and routes keys via secretEnv', () => {
    const cfg = parseActionConfig(
      's3',
      makeGetter({
        bucket: 'cache-bucket',
        region: 'us-west-2',
        endpoint: 'http://localhost:9000',
        'force-path-style': 'true',
        'access-key-id': 'AKIA',
        'secret-access-key': 'SECRET',
        'session-token': 'TOK',
        key: 'node-v1',
        path: 'node_modules',
      }),
      true,
    );

    assert.ok(cfg.backendArgs.includes('--s3-bucket=cache-bucket'));
    assert.ok(cfg.backendArgs.includes('--s3-region=us-west-2'));
    assert.ok(cfg.backendArgs.includes('--s3-endpoint=http://localhost:9000'));
    assert.ok(cfg.backendArgs.includes('--s3-force-path-style=true'));
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_S3_ACCESS_KEY_ID, 'AKIA');
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_S3_SECRET_ACCESS_KEY, 'SECRET');
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_S3_SESSION_TOKEN, 'TOK');
  });

  it('parses remote inputs for bazel-grpc and http', () => {
    const cfg = parseActionConfig(
      'remote',
      makeGetter({
        protocol: 'bazel-grpc',
        endpoint: 'grpcs://cache.example.com:443',
        'instance-name': 'main',
        'bearer-token': 'tok-123',
        'headers-json': '{"x-api-key":"abc"}',
        'allow-unauthenticated': 'true',
        tls: 'true',
        key: 'bazel-v1',
        path: 'dist',
      }),
      true,
    );

    assert.ok(cfg.backendArgs.includes('--remote-protocol=bazel-grpc'));
    assert.ok(cfg.backendArgs.includes('--remote-endpoint=grpcs://cache.example.com:443'));
    assert.ok(cfg.backendArgs.includes('--remote-instance-name=main'));
    assert.ok(cfg.backendArgs.includes('--remote-tls=true'));
    assert.ok(cfg.backendArgs.includes('--remote-allow-unauthenticated=true'));
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_REMOTE_BEARER_TOKEN, 'tok-123');
    assert.equal(cfg.secretEnv.ACTIONS_CACHE_REMOTE_HEADERS_JSON, '{"x-api-key":"abc"}');
  });

  it('parses local inputs and enforces required fields', () => {
    const cfg = parseActionConfig(
      'local',
      makeGetter({
        directory: '/mnt/cache',
        'max-age': '72h',
        'working-directory': 'packages/app',
        key: 'local-v1',
        path: '.turbo',
      }),
      true,
    );

    assert.ok(cfg.backendArgs.includes('--local-dir=/mnt/cache'));
    assert.ok(cfg.backendArgs.includes('--local-max-age=72h'));
    assert.ok(cfg.backendArgs.includes('--working-dir=packages/app'));

    assert.throws(
      () => parseActionConfig('gcs', makeGetter({ key: 'k', path: 'p' }), true),
      /bucket/,
    );
    assert.throws(
      () => parseActionConfig('s3', makeGetter({ key: 'k', path: 'p' }), true),
      /bucket/,
    );
    assert.throws(
      () => parseActionConfig('remote', makeGetter({ key: 'k', path: 'p' }), true),
      /endpoint/,
    );
    assert.throws(
      () => parseActionConfig('local', makeGetter({ key: 'k', path: 'p' }), true),
      /directory/,
    );
    assert.throws(
      () => parseActionConfig('local', makeGetter({ directory: '/tmp', path: 'p' }), true),
      /key/,
    );
    assert.throws(
      () => parseActionConfig('local', makeGetter({ directory: '/tmp', key: 'k' }), true),
      /path/,
    );
  });
});
