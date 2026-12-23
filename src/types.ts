export type BackendType = 'gcs' | 's3' | 'remote' | 'local';

export type ActionMode = 'main' | 'post' | 'restore' | 'save';

export interface RestoreOutput {
  backend: string;
  layout?: string;
  cacheHit: boolean;
  matchedKey: string;
  primaryKey: string;
  lookupOnly: boolean;
  shards: number;
  filesExtracted: number;
  bytesExtracted: number;
  restoredAt?: string;
  durationMs: number;
}

export interface SaveOutput {
  backend: string;
  layout?: string;
  saved: boolean;
  skippedReason?: string;
  key: string;
  shards: number;
  filesArchived: number;
  filesDeduplicated?: number;
  filesPruned?: number;
  accessFilterWarning?: string;
  bytesWritten: number;
  durationMs: number;
}

export interface ParsedActionConfig {
  backend: BackendType;
  key: string;
  paths: string[];
  restoreKeys: string[];
  layout: string;
  compression: string;
  shards: number;
  concurrency: number;
  onlyAccessed: boolean;
  accessedSince: string;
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
