/*
 * Strings that JavaScript allows but PostgreSQL cannot store.
 *
 * - U+0000 (NUL). TEXT rejects it ("invalid byte sequence for encoding UTF8:
 *   0x00"), and so does JSONB ("unsupported Unicode escape sequence"), in
 *   values and in object keys alike.
 * - Lone UTF-16 surrogates (e.g. "\ud800" with no partner). They are not
 *   Unicode characters, so they have no UTF-8 encoding. In a JSONB value
 *   PostgreSQL rejects the escape; in a TEXT parameter node-postgres silently
 *   replaces them with U+FFFD, so two different idempotency keys could be
 *   stored as the same key.
 *
 * Both must be caught before the query. A PostgreSQL error inside a
 * caller's transaction aborts that whole transaction, the same reason
 * enqueue() never relies on catching a duplicate-key error.
 */

export interface UnstorableText {
  /** Where the bad string is: object keys and array indexes from the root. */
  path: (string | number)[];
  reason: string;
}

export function unstorableReason(s: string): string | null {
  if (s.includes('\u0000')) return 'contains \\u0000 (NUL), which PostgreSQL cannot store';
  if (!s.isWellFormed()) return 'contains a lone UTF-16 surrogate, which is not valid Unicode';
  return null;
}

/**
 * Makes any string storable in a TEXT column, keeping it readable: NUL
 * becomes the six visible characters \u0000 and each lone surrogate becomes U+FFFD.
 * For text we produce ourselves (error messages), where rejecting is not an
 * option: the write must succeed. Input from API callers is rejected with
 * 400 instead (unstorableReason), so their data is never silently altered.
 */
export function toStorableText(s: string): string {
  return s.replaceAll('\u0000', '\\u0000').toWellFormed();
}

/**
 * Returns the location of a string or object key in a JSON value that
 * PostgreSQL cannot store, or null if there is none. Walks with an explicit
 * stack rather than recursion, so a deeply nested payload cannot overflow
 * the call stack.
 */
export function findUnstorableText(value: unknown): UnstorableText | null {
  // Each node links to its parent; the path is built only when something is
  // found. Copying the path at every level would cost O(depth^2).
  interface Node {
    value: unknown;
    key: string | number | null;
    parent: Node | null;
  }
  const pathOf = (node: Node, extra?: string): (string | number)[] => {
    const path: (string | number)[] = extra === undefined ? [] : [extra];
    for (let n: Node | null = node; n !== null && n.key !== null; n = n.parent) path.push(n.key);
    return path.reverse();
  };

  const stack: Node[] = [{ value, key: null, parent: null }];
  while (stack.length > 0) {
    const node = stack.pop()!;
    const v = node.value;
    if (typeof v === 'string') {
      const reason = unstorableReason(v);
      if (reason) return { path: pathOf(node), reason };
    } else if (Array.isArray(v)) {
      for (let i = v.length - 1; i >= 0; i--) stack.push({ value: v[i], key: i, parent: node });
    } else if (v !== null && typeof v === 'object') {
      const entries = Object.entries(v);
      for (let i = entries.length - 1; i >= 0; i--) {
        const [k, child] = entries[i]!;
        const keyReason = unstorableReason(k);
        if (keyReason) return { path: pathOf(node, k), reason: `object key ${keyReason}` };
        stack.push({ value: child, key: k, parent: node });
      }
    }
  }
  return null;
}
