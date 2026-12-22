import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

export const DEFAULT_REPO = 'ludocrata/actions-cache';
export const DEFAULT_BINARY_VERSION = '0.1.0';

export interface ResolveBinaryOptions {
  explicitPath?: string;
  version?: string;
  repo?: string;
  githubToken?: string;
  toolCacheDir?: string;
  actionRootDir?: string;
  platform?: NodeJS.Platform;
  arch?: string;
  log?: (msg: string) => void;
  fetchImpl?: typeof fetch;
}

export function mapPlatform(platform: NodeJS.Platform): string {
  switch (platform) {
    case 'linux':
      return 'linux';
    case 'darwin':
      return 'darwin';
    case 'win32':
      return 'windows';
    default:
      throw new Error(`Unsupported OS platform: ${platform}`);
  }
}

export function mapArch(arch: string): string {
  switch (arch) {
    case 'x64':
      return 'amd64';
    case 'arm64':
      return 'arm64';
    default:
      throw new Error(`Unsupported CPU architecture: ${arch}`);
  }
}

export function parseChecksums(content: string): Map<string, string> {
  const map = new Map<string, string>();
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }
    const match = /^([a-fA-F0-9]{64})\s+\*?(.+)$/.exec(line);
    if (match?.[1] && match[2]) {
      map.set(match[2].trim(), match[1].toLowerCase());
    }
  }
  return map;
}

export function verifySha256(data: Buffer, expectedHex: string, filename: string): void {
  const actual = createHash('sha256').update(data).digest('hex');
  if (actual !== expectedHex.toLowerCase()) {
    throw new Error(
      `SHA-256 checksum mismatch for ${filename}: expected ${expectedHex.toLowerCase()}, got ${actual}`,
    );
  }
}

function binaryFileName(platform: NodeJS.Platform): string {
  return platform === 'win32' ? 'actions-cache.exe' : 'actions-cache';
}

interface GitHubReleaseAsset {
  name: string;
  url: string;
  browser_download_url: string;
}

interface GitHubReleaseResponse {
  assets: GitHubReleaseAsset[];
}

async function downloadReleaseAsset(
  repo: string,
  version: string,
  assetName: string,
  checksumName: string,
  githubToken: string,
  fetchImpl: typeof fetch,
): Promise<{ archiveBytes: Buffer; checksumsText: string }> {
  const tag = version.startsWith('v') ? version : `v${version}`;

  if (githubToken) {
    const releaseUrl = `https://api.github.com/repos/${repo}/releases/tags/${encodeURIComponent(tag)}`;
    const releaseResp = await fetchImpl(releaseUrl, {
      headers: {
        Authorization: `Bearer ${githubToken}`,
        Accept: 'application/vnd.github+json',
        'User-Agent': 'ludocrata-actions-cache',
      },
    });
    if (!releaseResp.ok) {
      throw new Error(`GitHub Releases API returned HTTP ${releaseResp.status} for ${repo}@${tag}`);
    }
    const release = (await releaseResp.json()) as GitHubReleaseResponse;
    const archiveAsset = release.assets.find((a) => a.name === assetName);
    const checksumAsset = release.assets.find((a) => a.name === checksumName);
    if (!archiveAsset || !checksumAsset) {
      throw new Error(
        `Release ${repo}@${tag} is missing required assets (${assetName}, ${checksumName})`,
      );
    }

    const downloadAuthHeaders = {
      Authorization: `Bearer ${githubToken}`,
      Accept: 'application/octet-stream',
      'User-Agent': 'ludocrata-actions-cache',
    };

    const [archiveResp, checksumResp] = await Promise.all([
      fetchImpl(archiveAsset.url, { headers: downloadAuthHeaders }),
      fetchImpl(checksumAsset.url, { headers: downloadAuthHeaders }),
    ]);
    if (!archiveResp.ok) {
      throw new Error(`Failed to download ${assetName}: HTTP ${archiveResp.status}`);
    }
    if (!checksumResp.ok) {
      throw new Error(`Failed to download ${checksumName}: HTTP ${checksumResp.status}`);
    }
    return {
      archiveBytes: Buffer.from(await archiveResp.arrayBuffer()),
      checksumsText: await checksumResp.text(),
    };
  }

  const base = `https://github.com/${repo}/releases/download/${encodeURIComponent(tag)}`;
  const [archiveResp, checksumResp] = await Promise.all([
    fetchImpl(`${base}/${assetName}`, { headers: { 'User-Agent': 'ludocrata-actions-cache' } }),
    fetchImpl(`${base}/${checksumName}`, { headers: { 'User-Agent': 'ludocrata-actions-cache' } }),
  ]);
  if (!archiveResp.ok) {
    throw new Error(`Failed to download ${base}/${assetName}: HTTP ${archiveResp.status}`);
  }
  if (!checksumResp.ok) {
    throw new Error(`Failed to download ${base}/${checksumName}: HTTP ${checksumResp.status}`);
  }
  return {
    archiveBytes: Buffer.from(await archiveResp.arrayBuffer()),
    checksumsText: await checksumResp.text(),
  };
}

function tryBuildFromLocalSource(
  actionRootDir: string,
  destPath: string,
  log: (msg: string) => void,
): string | null {
  const goMain = join(actionRootDir, 'cmd', 'actions-cache', 'main.go');
  if (!existsSync(goMain)) {
    return null;
  }

  log(`Building actions-cache Go engine from local source at ${actionRootDir}`);
  mkdirSync(dirname(destPath), { recursive: true });
  execFileSync('go', ['build', '-o', destPath, './cmd/actions-cache'], {
    cwd: actionRootDir,
    stdio: 'pipe',
  });
  chmodSync(destPath, 0o755);
  return destPath;
}

export async function resolveBinary(options: ResolveBinaryOptions = {}): Promise<string> {
  const log = options.log ?? (() => {});
  const platform = options.platform ?? process.platform;
  const arch = options.arch ?? process.arch;
  const fetchImpl = options.fetchImpl ?? fetch;
  const binName = binaryFileName(platform);

  // 1. Explicit binary path override (input or environment variable)
  const explicit = (options.explicitPath || process.env.ACTIONS_CACHE_BINARY || '').trim();
  if (explicit) {
    const resolved = resolve(explicit);
    if (!existsSync(resolved)) {
      throw new Error(`Configured actions-cache binary not found at ${resolved}`);
    }
    return resolved;
  }

  const version = (options.version || DEFAULT_BINARY_VERSION).replace(/^v/, '');
  const repo = options.repo || DEFAULT_REPO;
  const goOS = mapPlatform(platform);
  const goArch = mapArch(arch);

  // 2. Runner tool-cache hit
  const toolCacheRoot = options.toolCacheDir ?? process.env.RUNNER_TOOL_CACHE ?? '';
  const cachedDir = toolCacheRoot
    ? join(toolCacheRoot, 'actions-cache', version, `${goOS}-${goArch}`)
    : join(tmpdir(), 'actions-cache-bin', version, `${goOS}-${goArch}`);
  const cachedBinary = join(cachedDir, binName);
  if (existsSync(cachedBinary)) {
    log(`Using cached actions-cache binary: ${cachedBinary}`);
    return cachedBinary;
  }

  // 3. Download verified SHA-256 release binary from GitHub Releases
  const assetName = `actions-cache_${version}_${goOS}_${goArch}.tar.gz`;
  const checksumName = 'checksums.txt';
  const token = options.githubToken ?? process.env.GITHUB_TOKEN ?? '';

  try {
    log(`Downloading ${assetName} from ${repo}@v${version}`);
    const { archiveBytes, checksumsText } = await downloadReleaseAsset(
      repo,
      version,
      assetName,
      checksumName,
      token,
      fetchImpl,
    );

    const checksums = parseChecksums(checksumsText);
    const expected = checksums.get(assetName);
    if (!expected) {
      throw new Error(`Checksum entry for ${assetName} not found in ${checksumName}`);
    }
    verifySha256(archiveBytes, expected, assetName);

    const workDir = mkdtempSync(join(tmpdir(), 'actions-cache-extract-'));
    try {
      const archiveFile = join(workDir, assetName);
      writeFileSync(archiveFile, archiveBytes);
      execFileSync('tar', ['-xzf', archiveFile, '-C', workDir], { stdio: 'pipe' });

      const extracted = join(workDir, binName);
      if (!existsSync(extracted)) {
        throw new Error(`Expected binary ${binName} not found inside ${assetName}`);
      }
      mkdirSync(cachedDir, { recursive: true });
      copyFileSync(extracted, cachedBinary);
      chmodSync(cachedBinary, 0o755);
      return cachedBinary;
    } finally {
      rmSync(workDir, { recursive: true, force: true });
    }
  } catch (downloadErr) {
    // 4. Local Go source fallback (for dev, PR branches, and unpublished tags)
    const rootDir = options.actionRootDir ?? resolve(dirname(process.argv[1] ?? '.'), '..');
    try {
      const built = tryBuildFromLocalSource(rootDir, cachedBinary, log);
      if (built) {
        return built;
      }
    } catch (buildErr) {
      const dlMsg = downloadErr instanceof Error ? downloadErr.message : String(downloadErr);
      const bMsg = buildErr instanceof Error ? buildErr.message : String(buildErr);
      throw new Error(
        `Failed to download release binary (${dlMsg}) and local Go build fallback failed (${bMsg})`,
      );
    }

    const dlMsg = downloadErr instanceof Error ? downloadErr.message : String(downloadErr);
    throw new Error(
      `Failed to resolve actions-cache binary v${version} (${dlMsg}). Provide binary-path, ensure release v${version} exists, or run on a runner with Go installed.`,
    );
  }
}
