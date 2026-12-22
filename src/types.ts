export type BackendType = 'gcs' | 's3' | 'remote' | 'local';

export type ActionMode = 'main' | 'post' | 'restore' | 'save';

export interface RestoreOutput {
  backend: string;
  cacheHit: boolean;
  matchedKey: string;
  primaryKey: string;
  lookupOnly: boolean;
  filesExtracted: number;
  bytesExtracted: number;
  durationMs: number;
}

export interface SaveOutput {
  backend: string;
  saved: boolean;
  skippedReason?: string;
  key: string;
  filesArchived: number;
  bytesWritten: number;
  durationMs: number;
}

export interface ParsedActionConfig {
  backend: BackendType;
  key: string;
  paths: string[];
  restoreKeys: string[];
  compression: string;
  save: boolean;
  forceSave: boolean;
  lookupOnly: boolean;
  failOnCacheMiss: boolean;
  binaryPath: string;
  binaryVersion: string;
  githubToken: string;
  backendArgs: string[];
  secretEnv: Record<string, string>;
}
