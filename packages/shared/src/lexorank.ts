/**
 * Minimal LexoRank / Fractional Indexing helper for O(1) column reordering.
 *
 * WHY Fractional Indexing?
 * If column positions were integers (1, 2, 3...), moving column 20 to position 1
 * would require updating 20 rows. With lexicographical midpoint strings ("a0" < "a0U" < "a1"),
 * moving a column anywhere updates ONLY 1 row in `sheet_columns`.
 */

const ALPHABET = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';
const BASE = ALPHABET.length;

/** Generates initial evenly spaced rank keys for columns 0..N-1 (e.g. "a00", "a01", ...). */
export function initialRank(index: number): string {
  const high = Math.floor(index / BASE);
  const low = index % BASE;
  return `a${ALPHABET[high] ?? 'z'}${ALPHABET[low] ?? '0'}`;
}

/**
 * Computes a string strictly between `prev` and `next` in ASCII lexicographical order.
 * Pass null for `prev` to insert at the beginning, or null for `next` to append at the end.
 */
export function midpointRank(prev: string | null, next: string | null): string {
  const a = prev ?? '0';
  const b = next ?? 'zzzzzz';

  if (a >= b) {
    throw new Error(`Invalid LexoRank bounds: prev (${a}) must be < next (${b})`);
  }

  let i = 0;
  let result = '';

  while (true) {
    const aIdx = i < a.length ? ALPHABET.indexOf(a[i]) : 0;
    const bIdx = i < b.length ? ALPHABET.indexOf(b[i]) : BASE - 1;

    if (aIdx === bIdx) {
      result += ALPHABET[aIdx];
      i++;
      continue;
    }

    if (bIdx - aIdx > 1) {
      const mid = Math.floor((aIdx + bIdx) / 2);
      return result + ALPHABET[mid];
    }

    // Adjacent characters (e.g. 'a' and 'b'): keep `a`'s char and extend with midpoint suffix
    result += ALPHABET[aIdx];
    i++;
    const nextA = i < a.length ? ALPHABET.indexOf(a[i]) : 0;
    const mid = Math.floor((nextA + BASE) / 2);
    return result + ALPHABET[mid];
  }
}
