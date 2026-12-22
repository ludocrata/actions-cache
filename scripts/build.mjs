import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { build } from 'esbuild';

const BACKENDS = ['gcs', 's3', 'remote', 'local'];
const MODES = ['main', 'post', 'restore', 'save'];

rmSync('dist', { recursive: true, force: true });
mkdirSync('dist', { recursive: true });

await build({
  entryPoints: ['src/entrypoint.ts'],
  outfile: 'dist/core.cjs',
  bundle: true,
  platform: 'node',
  target: 'node24',
  format: 'cjs',
  minify: true,
  sourcemap: false,
  logLevel: 'info',
});

for (const backend of BACKENDS) {
  for (const mode of MODES) {
    const shim = `'use strict';\nrequire('./core.cjs').run('${backend}', '${mode}');\n`;
    writeFileSync(`dist/${backend}-${mode}.cjs`, shim, 'utf8');
  }
}
