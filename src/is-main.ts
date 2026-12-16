import path from 'node:path';
import { fileURLToPath } from 'node:url';

/**
 * True when the module at `moduleUrl` is the script node was started with.
 * Compares resolved paths case-insensitively on Windows, where the same file
 * can be reached as d:\x.ts or D:\x.ts depending on how node was invoked.
 */
export function isMainModule(moduleUrl: string): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  const a = path.resolve(fileURLToPath(moduleUrl));
  const b = path.resolve(entry);
  return process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
}
