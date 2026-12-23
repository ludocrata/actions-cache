import { execFileSync } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import * as core from '@actions/core';
import { resolveBinary } from './binary.ts';
import { parseActionConfig } from './inputs.ts';
import type { ActionMode, BackendType, RestoreOutput, SaveOutput } from './types.ts';

const STATE_KEY_SHOULD_SAVE = 'should-save';
const STATE_KEY_CACHE_HIT = 'cache-hit';
const STATE_KEY_PRIMARY_KEY = 'cache-primary-key';
const STATE_KEY_BINARY_PATH = 'binary-path';
const STATE_KEY_RESTORED_AT = 'cache-restored-at';

export interface RunnerDeps {
  getInput: (name: string) => string;
  getState: (name: string) => string;
  saveState: (name: string, value: string) => void;
  setOutput: (name: string, value: string) => void;
  setFailed: (message: string) => void;
  info: (message: string) => void;
  warning: (message: string) => void;
  execBinary: (binary: string, args: string[], extraEnv: Record<string, string>) => string;
  resolveBinaryFn: typeof resolveBinary;
  actionRootDir?: string;
}

function defaultExecBinary(
  binary: string,
  args: string[],
  extraEnv: Record<string, string>,
): string {
  return execFileSync(binary, args, {
    encoding: 'utf8',
    env: { ...process.env, ...extraEnv },
    maxBuffer: 16 * 1024 * 1024,
  });
}

function createDefaultDeps(): RunnerDeps {
  return {
    getInput: (name) => core.getInput(name),
    getState: (name) => core.getState(name),
    saveState: (name, value) => core.saveState(name, value),
    setOutput: (name, value) => core.setOutput(name, value),
    setFailed: (message) => core.setFailed(message),
    info: (message) => core.info(message),
    warning: (message) => core.warning(message),
    execBinary: defaultExecBinary,
    resolveBinaryFn: resolveBinary,
    actionRootDir: resolve(dirname(process.argv[1] ?? '.'), '..'),
  };
}

export async function runAction(
  backend: BackendType,
  mode: ActionMode,
  customDeps?: Partial<RunnerDeps>,
): Promise<void> {
  const deps: RunnerDeps = { ...createDefaultDeps(), ...customDeps };

  try {
    switch (mode) {
      case 'main':
        await executeRestore(backend, true, deps);
        break;
      case 'restore':
        await executeRestore(backend, false, deps);
        break;
      case 'post':
        await executePostSave(backend, deps);
        break;
      case 'save':
        await executeStandaloneSave(backend, deps);
        break;
    }
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    deps.setFailed(message);
  }
}

async function executeRestore(
  backend: BackendType,
  unified: boolean,
  deps: RunnerDeps,
): Promise<void> {
  const cfg = parseActionConfig(backend, deps.getInput, unified && !parseLookupOnly(deps));
  const binary = await deps.resolveBinaryFn({
    explicitPath: cfg.binaryPath,
    version: cfg.binaryVersion,
    githubToken: cfg.githubToken,
    ...(deps.actionRootDir ? { actionRootDir: deps.actionRootDir } : {}),
    log: deps.info,
  });

  if (unified) {
    deps.saveState(STATE_KEY_BINARY_PATH, binary);
    deps.saveState(STATE_KEY_PRIMARY_KEY, cfg.key);
    deps.saveState(STATE_KEY_SHOULD_SAVE, String(cfg.save && !cfg.lookupOnly));
  }

  const args = [
    'restore',
    ...cfg.backendArgs,
    `--key=${cfg.key}`,
    `--concurrency=${cfg.concurrency}`,
  ];
  for (const rk of cfg.restoreKeys) {
    args.push(`--restore-key=${rk}`);
  }
  if (cfg.lookupOnly) {
    args.push('--lookup-only=true');
  }
  if (cfg.failOnCacheMiss) {
    args.push('--fail-on-miss=true');
  }

  const stdout = deps.execBinary(binary, args, cfg.secretEnv);
  const result = JSON.parse(stdout.trim()) as RestoreOutput;

  const restoredAt = result.restoredAt || new Date().toISOString();
  deps.setOutput('cache-hit', String(result.cacheHit));
  deps.setOutput('cache-matched-key', result.matchedKey || '');
  deps.setOutput('cache-primary-key', result.primaryKey || cfg.key);
  deps.setOutput('cache-restored', String(Boolean(result.matchedKey)));
  deps.setOutput('cache-restore-timestamp', restoredAt);

  if (unified) {
    deps.saveState(STATE_KEY_CACHE_HIT, String(result.cacheHit));
    deps.saveState(STATE_KEY_RESTORED_AT, restoredAt);
  }

  const layoutLabel = result.layout ? `, layout=${result.layout}` : '';
  const shardLabel =
    result.layout === 'chunked' && result.shards > 1 ? `, ${result.shards} shards` : '';
  if (result.cacheHit) {
    deps.info(
      `Cache hit [${result.backend}] for exact key "${result.matchedKey}" (${result.filesExtracted} files, ${result.bytesExtracted} bytes${layoutLabel}${shardLabel} in ${result.durationMs}ms).`,
    );
  } else if (result.matchedKey) {
    deps.info(
      `Cache restored [${result.backend}] from fallback key "${result.matchedKey}" (${result.filesExtracted} files, ${result.bytesExtracted} bytes${layoutLabel}${shardLabel} in ${result.durationMs}ms).`,
    );
  } else {
    deps.info(`Cache miss [${result.backend}] for key "${cfg.key}" (${result.durationMs}ms).`);
  }
}

function parseLookupOnly(deps: RunnerDeps): boolean {
  return deps.getInput('lookup-only').trim().toLowerCase() === 'true';
}

async function executePostSave(backend: BackendType, deps: RunnerDeps): Promise<void> {
  const shouldSave = deps.getState(STATE_KEY_SHOULD_SAVE);
  if (shouldSave !== 'true') {
    deps.info('Skipping cache save (conditional "save" is false or "lookup-only" is true).');
    return;
  }

  const cfg = parseActionConfig(backend, deps.getInput, true);
  const primaryHit = deps.getState(STATE_KEY_CACHE_HIT) === 'true';
  if (primaryHit && !cfg.forceSave) {
    deps.info(
      `Cache hit occurred on primary key "${cfg.key}"; skipping upload (set force-save: true to overwrite).`,
    );
    return;
  }

  const binary =
    deps.getState(STATE_KEY_BINARY_PATH) ||
    (await deps.resolveBinaryFn({
      explicitPath: cfg.binaryPath,
      version: cfg.binaryVersion,
      githubToken: cfg.githubToken,
      ...(deps.actionRootDir ? { actionRootDir: deps.actionRootDir } : {}),
      log: deps.info,
    }));

  const args = [
    'save',
    ...cfg.backendArgs,
    `--key=${cfg.key}`,
    `--layout=${cfg.layout}`,
    `--compression=${cfg.compression}`,
    `--shards=${cfg.shards}`,
    `--concurrency=${cfg.concurrency}`,
  ];
  for (const p of cfg.paths) {
    args.push(`--path=${p}`);
  }
  if (cfg.forceSave) {
    args.push('--force=true');
  }
  if (cfg.onlyAccessed) {
    args.push('--only-accessed=true');
    const cutoff = cfg.accessedSince || deps.getState(STATE_KEY_RESTORED_AT);
    if (cutoff) {
      args.push(`--accessed-since=${cutoff}`);
    }
  }

  const stdout = deps.execBinary(binary, args, cfg.secretEnv);
  const result = JSON.parse(stdout.trim()) as SaveOutput;

  if (result.accessFilterWarning) {
    deps.warning(result.accessFilterWarning);
  }
  if (result.saved) {
    const layoutLabel = result.layout ? `, layout=${result.layout}` : '';
    const shardLabel =
      result.layout === 'chunked' && result.shards > 1 ? `, ${result.shards} shards` : '';
    const dedupLabel = result.filesDeduplicated ? `, ${result.filesDeduplicated} deduplicated` : '';
    const prunedLabel = result.filesPruned ? `, pruned ${result.filesPruned} unaccessed` : '';
    deps.info(
      `Cache saved [${result.backend}] for key "${result.key}" (${result.filesArchived} files, ${result.bytesWritten} bytes${layoutLabel}${shardLabel}${dedupLabel}${prunedLabel} in ${result.durationMs}ms).`,
    );
  } else {
    deps.info(
      `Cache save skipped [${result.backend}] for key "${result.key}": ${result.skippedReason ?? 'already exists'}.`,
    );
  }
}

async function executeStandaloneSave(backend: BackendType, deps: RunnerDeps): Promise<void> {
  const cfg = parseActionConfig(backend, deps.getInput, true);
  if (!cfg.save) {
    deps.info('Skipping cache save because conditional "save" input evaluated to false.');
    deps.setOutput('cache-saved', 'false');
    return;
  }

  const binary = await deps.resolveBinaryFn({
    explicitPath: cfg.binaryPath,
    version: cfg.binaryVersion,
    githubToken: cfg.githubToken,
    ...(deps.actionRootDir ? { actionRootDir: deps.actionRootDir } : {}),
    log: deps.info,
  });

  const args = [
    'save',
    ...cfg.backendArgs,
    `--key=${cfg.key}`,
    `--layout=${cfg.layout}`,
    `--compression=${cfg.compression}`,
    `--shards=${cfg.shards}`,
    `--concurrency=${cfg.concurrency}`,
  ];
  for (const p of cfg.paths) {
    args.push(`--path=${p}`);
  }
  if (cfg.forceSave) {
    args.push('--force=true');
  }
  if (cfg.onlyAccessed) {
    args.push('--only-accessed=true');
    if (cfg.accessedSince) {
      args.push(`--accessed-since=${cfg.accessedSince}`);
    }
  }

  const stdout = deps.execBinary(binary, args, cfg.secretEnv);
  const result = JSON.parse(stdout.trim()) as SaveOutput;
  deps.setOutput('cache-saved', String(result.saved));

  if (result.accessFilterWarning) {
    deps.warning(result.accessFilterWarning);
  }
  if (result.saved) {
    const layoutLabel = result.layout ? `, layout=${result.layout}` : '';
    const shardLabel =
      result.layout === 'chunked' && result.shards > 1 ? `, ${result.shards} shards` : '';
    const dedupLabel = result.filesDeduplicated ? `, ${result.filesDeduplicated} deduplicated` : '';
    const prunedLabel = result.filesPruned ? `, pruned ${result.filesPruned} unaccessed` : '';
    deps.info(
      `Cache saved [${result.backend}] for key "${result.key}" (${result.filesArchived} files, ${result.bytesWritten} bytes${layoutLabel}${shardLabel}${dedupLabel}${prunedLabel} in ${result.durationMs}ms).`,
    );
  } else {
    deps.info(
      `Cache save skipped [${result.backend}] for key "${result.key}": ${result.skippedReason ?? 'already exists'}.`,
    );
  }
}
