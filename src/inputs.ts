import type { BackendType, ParsedActionConfig } from './types.ts';

export type InputGetter = (name: string) => string;

export function parseMultiline(raw: string): string[] {
  return raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0 && !line.startsWith('#'));
}

export function parseBoolean(raw: string, defaultValue: boolean): boolean {
  const normalized = raw.trim().toLowerCase();
  if (normalized === '') {
    return defaultValue;
  }
  if (normalized === 'true' || normalized === '1' || normalized === 'yes') {
    return true;
  }
  if (normalized === 'false' || normalized === '0' || normalized === 'no') {
    return false;
  }
  throw new Error(`Invalid boolean input value: "${raw}"`);
}

export function parsePositiveInt(raw: string, defaultValue: number, name: string): number {
  const trimmed = raw.trim();
  if (trimmed === '') {
    return defaultValue;
  }
  if (!/^\d+$/.test(trimmed)) {
    throw new Error(`Invalid integer input for "${name}": "${raw}"`);
  }
  const value = Number.parseInt(trimmed, 10);
  if (value <= 0) {
    throw new Error(`Input "${name}" must be a positive integer, got "${raw}"`);
  }
  return value;
}

export function parseActionConfig(
  backend: BackendType,
  getInput: InputGetter,
  requirePaths: boolean,
): ParsedActionConfig {
  const key = getInput('key').trim();
  if (!key) {
    throw new Error('Input "key" is required.');
  }

  const paths = parseMultiline(getInput('path'));
  if (requirePaths && paths.length === 0) {
    throw new Error('Input "path" is required and must contain at least one path or pattern.');
  }

  const restoreKeys = parseMultiline(getInput('restore-keys'));
  const layout = getInput('layout').trim() || 'auto';
  const compression = getInput('compression').trim() || 'zstd';
  const shards = parsePositiveInt(getInput('shards'), 8, 'shards');
  const concurrency = parsePositiveInt(getInput('concurrency'), 8, 'concurrency');
  const onlyAccessed = parseBoolean(getInput('only-accessed'), false);
  const accessedSince = getInput('accessed-since').trim();
  const workingDirectory = getInput('working-directory').trim();
  const prefix = getInput('prefix').trim();

  const save = parseBoolean(getInput('save'), true);
  const forceSave = parseBoolean(getInput('force-save'), false);
  const lookupOnly = parseBoolean(getInput('lookup-only'), false);
  const failOnCacheMiss = parseBoolean(getInput('fail-on-cache-miss'), false);

  const binaryPath = getInput('binary-path').trim();
  const binaryVersion = getInput('binary-version').trim();
  const githubToken = getInput('github-token').trim();

  const backendArgs: string[] = [`--backend=${backend}`];
  const secretEnv: Record<string, string> = {};

  if (prefix) {
    backendArgs.push(`--prefix=${prefix}`);
  }
  if (workingDirectory) {
    backendArgs.push(`--working-dir=${workingDirectory}`);
  }

  switch (backend) {
    case 'gcs': {
      const bucket = getInput('bucket').trim();
      if (!bucket) {
        throw new Error('GCS backend requires input "bucket".');
      }
      backendArgs.push(`--gcs-bucket=${bucket}`);

      const transport = getInput('transport').trim() || 'auto';
      backendArgs.push(`--gcs-transport=${transport}`);

      const endpoint = getInput('endpoint').trim();
      if (endpoint) {
        backendArgs.push(`--gcs-endpoint=${endpoint}`);
      }

      const credentialsFile = getInput('credentials-file').trim();
      if (credentialsFile) {
        backendArgs.push(`--gcs-credentials-file=${credentialsFile}`);
      }

      const credentialsJson = getInput('credentials-json').trim();
      if (credentialsJson) {
        secretEnv.ACTIONS_CACHE_GCS_CREDENTIALS_JSON = credentialsJson;
      }

      if (parseBoolean(getInput('insecure-no-auth'), false)) {
        backendArgs.push('--gcs-insecure-no-auth=true');
      }

      const chunkSize = getInput('chunk-size').trim();
      if (chunkSize) {
        backendArgs.push(`--gcs-chunk-size=${chunkSize}`);
      }
      break;
    }

    case 's3': {
      const bucket = getInput('bucket').trim();
      if (!bucket) {
        throw new Error('S3 backend requires input "bucket".');
      }
      backendArgs.push(`--s3-bucket=${bucket}`);

      const region = getInput('region').trim();
      if (region) {
        backendArgs.push(`--s3-region=${region}`);
      }

      const endpoint = getInput('endpoint').trim();
      if (endpoint) {
        backendArgs.push(`--s3-endpoint=${endpoint}`);
      }

      if (parseBoolean(getInput('force-path-style'), false)) {
        backendArgs.push('--s3-force-path-style=true');
      }

      const accessKeyId = getInput('access-key-id').trim();
      if (accessKeyId) {
        secretEnv.ACTIONS_CACHE_S3_ACCESS_KEY_ID = accessKeyId;
      }
      const secretAccessKey = getInput('secret-access-key').trim();
      if (secretAccessKey) {
        secretEnv.ACTIONS_CACHE_S3_SECRET_ACCESS_KEY = secretAccessKey;
      }
      const sessionToken = getInput('session-token').trim();
      if (sessionToken) {
        secretEnv.ACTIONS_CACHE_S3_SESSION_TOKEN = sessionToken;
      }
      break;
    }

    case 'remote': {
      const endpoint = getInput('endpoint').trim();
      if (!endpoint) {
        throw new Error('Remote backend requires input "endpoint".');
      }
      const protocol = getInput('protocol').trim() || 'http';
      backendArgs.push(`--remote-protocol=${protocol}`, `--remote-endpoint=${endpoint}`);

      const instanceName = getInput('instance-name').trim();
      if (instanceName) {
        backendArgs.push(`--remote-instance-name=${instanceName}`);
      }

      const username = getInput('username').trim();
      if (username) {
        backendArgs.push(`--remote-username=${username}`);
      }

      const tls = getInput('tls').trim();
      if (tls) {
        backendArgs.push(`--remote-tls=${tls}`);
      }

      if (parseBoolean(getInput('allow-unauthenticated'), false)) {
        backendArgs.push('--remote-allow-unauthenticated=true');
      }

      const bearerToken = getInput('bearer-token').trim();
      if (bearerToken) {
        secretEnv.ACTIONS_CACHE_REMOTE_BEARER_TOKEN = bearerToken;
      }
      const password = getInput('password').trim();
      if (password) {
        secretEnv.ACTIONS_CACHE_REMOTE_PASSWORD = password;
      }
      const headersJson = getInput('headers-json').trim();
      if (headersJson) {
        secretEnv.ACTIONS_CACHE_REMOTE_HEADERS_JSON = headersJson;
      }
      break;
    }

    case 'local': {
      const directory = getInput('directory').trim();
      if (!directory) {
        throw new Error('Local backend requires input "directory".');
      }
      backendArgs.push(`--local-dir=${directory}`);

      const maxAge = getInput('max-age').trim();
      if (maxAge) {
        backendArgs.push(`--local-max-age=${maxAge}`);
      }
      break;
    }
  }

  return {
    backend,
    key,
    paths,
    restoreKeys,
    layout,
    compression,
    shards,
    concurrency,
    onlyAccessed,
    accessedSince,
    save,
    forceSave,
    lookupOnly,
    failOnCacheMiss,
    binaryPath,
    binaryVersion,
    githubToken,
    backendArgs,
    secretEnv,
  };
}
