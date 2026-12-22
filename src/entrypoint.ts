import { runAction } from './runner.ts';
import type { ActionMode, BackendType } from './types.ts';

export async function run(backend: BackendType, mode: ActionMode): Promise<void> {
  await runAction(backend, mode);
}
