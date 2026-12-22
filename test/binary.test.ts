import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import {
  mapArch,
  mapPlatform,
  parseChecksums,
  resolveBinary,
  verifySha256,
} from '../src/binary.ts';

describe('binary resolver', () => {
  it('maps Node platform and arch to Go GOOS/GOARCH', () => {
    assert.equal(mapPlatform('linux'), 'linux');
    assert.equal(mapPlatform('darwin'), 'darwin');
    assert.equal(mapPlatform('win32'), 'windows');
    assert.throws(() => mapPlatform('freebsd'), /Unsupported OS/);

    assert.equal(mapArch('x64'), 'amd64');
    assert.equal(mapArch('arm64'), 'arm64');
    assert.throws(() => mapArch('s390x'), /Unsupported CPU/);
  });

  it('parses checksums and verifies SHA-256', () => {
    const data = Buffer.from('hello-binary');
    const hash = createHash('sha256').update(data).digest('hex');
    const parsed = parseChecksums(`# comment\n${hash}  actions-cache_0.1.0_linux_amd64.tar.gz\n`);
    assert.equal(parsed.get('actions-cache_0.1.0_linux_amd64.tar.gz'), hash);

    verifySha256(data, hash, 'test.tar.gz');
    assert.throws(() => verifySha256(data, '0'.repeat(64), 'test.tar.gz'), /mismatch/);
  });

  it('uses explicit binary path when provided', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'ac-bin-explicit-'));
    try {
      const bin = join(dir, 'actions-cache');
      writeFileSync(bin, '#!/bin/sh\necho ok\n', { mode: 0o755 });
      const resolved = await resolveBinary({ explicitPath: bin });
      assert.equal(resolved, bin);

      await assert.rejects(
        () => resolveBinary({ explicitPath: join(dir, 'missing') }),
        /not found/,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('downloads, verifies SHA-256, extracts, and caches release binary', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'ac-bin-dl-'));
    const toolCache = join(dir, 'tool-cache');
    try {
      // Create a genuine tar.gz containing a dummy actions-cache binary.
      const srcBin = join(dir, 'actions-cache');
      writeFileSync(srcBin, '#!/bin/sh\necho v0.1.0\n', { mode: 0o755 });
      const tarPath = join(dir, 'actions-cache_0.1.0_linux_amd64.tar.gz');
      execFileSync('tar', ['-czf', tarPath, '-C', dir, 'actions-cache']);
      const tarBytes = readFileSync(tarPath);
      const sha = createHash('sha256').update(tarBytes).digest('hex');
      const checksums = `${sha}  actions-cache_0.1.0_linux_amd64.tar.gz\n`;

      let fetchCount = 0;
      const mockFetch = (async (input: string | URL | Request) => {
        fetchCount++;
        const urlStr = String(input);
        if (urlStr.includes('/releases/tags/')) {
          return new Response(
            JSON.stringify({
              assets: [
                {
                  name: 'actions-cache_0.1.0_linux_amd64.tar.gz',
                  url: 'https://api.github.com/assets/1',
                  browser_download_url: 'https://example.invalid/1',
                },
                {
                  name: 'checksums.txt',
                  url: 'https://api.github.com/assets/2',
                  browser_download_url: 'https://example.invalid/2',
                },
              ],
            }),
            { status: 200 },
          );
        }
        if (urlStr.endsWith('/assets/1')) {
          return new Response(tarBytes, { status: 200 });
        }
        if (urlStr.endsWith('/assets/2')) {
          return new Response(checksums, { status: 200 });
        }
        return new Response('not found', { status: 404 });
      }) as typeof fetch;

      const resolved1 = await resolveBinary({
        version: '0.1.0',
        githubToken: 'ghs_test_token',
        toolCacheDir: toolCache,
        platform: 'linux',
        arch: 'x64',
        fetchImpl: mockFetch,
      });
      assert.ok(existsSync(resolved1));
      assert.equal(fetchCount, 3);

      // Second resolution hits tool-cache with zero network calls.
      const resolved2 = await resolveBinary({
        version: '0.1.0',
        githubToken: 'ghs_test_token',
        toolCacheDir: toolCache,
        platform: 'linux',
        arch: 'x64',
        fetchImpl: mockFetch,
      });
      assert.equal(resolved2, resolved1);
      assert.equal(fetchCount, 3);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('downloads public release without token and rejects missing releases cleanly', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'ac-bin-pub-'));
    const toolCache = join(dir, 'tool-cache');
    try {
      const srcBin = join(dir, 'actions-cache');
      writeFileSync(srcBin, '#!/bin/sh\necho v0.2.0\n', { mode: 0o755 });
      const tarPath = join(dir, 'actions-cache_0.2.0_darwin_arm64.tar.gz');
      execFileSync('tar', ['-czf', tarPath, '-C', dir, 'actions-cache']);
      const tarBytes = readFileSync(tarPath);
      const sha = createHash('sha256').update(tarBytes).digest('hex');

      const pubFetch = (async (input: string | URL | Request) => {
        const urlStr = String(input);
        if (urlStr.endsWith('.tar.gz')) {
          return new Response(tarBytes, { status: 200 });
        }
        if (urlStr.endsWith('checksums.txt')) {
          return new Response(`${sha}  actions-cache_0.2.0_darwin_arm64.tar.gz\n`, { status: 200 });
        }
        return new Response('not found', { status: 404 });
      }) as typeof fetch;

      const resolved = await resolveBinary({
        version: '0.2.0',
        githubToken: '',
        toolCacheDir: toolCache,
        platform: 'darwin',
        arch: 'arm64',
        fetchImpl: pubFetch,
      });
      assert.ok(existsSync(resolved));

      // Failing download with no local Go source throws descriptive error.
      const failFetch = (async () => new Response('missing', { status: 404 })) as typeof fetch;
      await assert.rejects(
        () =>
          resolveBinary({
            version: '9.9.9',
            githubToken: '',
            toolCacheDir: toolCache,
            actionRootDir: dir,
            platform: 'linux',
            arch: 'x64',
            fetchImpl: failFetch,
          }),
        /Failed to resolve actions-cache binary/,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
