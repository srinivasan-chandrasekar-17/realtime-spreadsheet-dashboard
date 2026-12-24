import type {
  ColumnFilter,
  SheetColumn,
  SheetSearchRequest,
} from '@rsd/shared';

export interface TranslatedEsQuery {
  routing: string;
  body: Record<string, unknown>;
}

/**
 * Adapter Pattern (SOLID):
 * Translates logical spreadsheet queries (`columnId: 'c7'`, operators, multi-column sort,
 * and deep pagination cursors) into Elasticsearch 8 Typed Slot Pooling DSL.
 *
 * WHY an Adapter?
 * The rest of the app (REST API, UI, tests) only speaks logical column IDs (`c1..cN`).
 * Slot pooling (`s_01`, `n_01`, `overflow.c25`) and PIT/`search_after` mechanics stay
 * completely encapsulated here.
 */
export class EsSlotQueryTranslator {
  translate(
    req: SheetSearchRequest,
    columns: SheetColumn[]
  ): TranslatedEsQuery {
    const colMap = new Map<string, SheetColumn>(
      columns.map((c) => [c.columnId, c])
    );

    const filterClauses: Record<string, unknown>[] = [
      // Always scope to the target sheet (pairs with _routing=sheet_id for single-shard execution)
      { term: { sheet_id: req.sheetId } },
    ];
    const mustClauses: Record<string, unknown>[] = [];

    // 1. Global full-text search across concatenated `_all_text`
    if (req.q && req.q.trim().length > 0) {
      mustClauses.push({
        match: {
          _all_text: {
            query: req.q.trim(),
            operator: 'and',
          },
        },
      });
    }

    // 2. Per-column filters translated to typed slots (or overflow.<colId>)
    for (const f of req.filters ?? []) {
      const col = colMap.get(f.columnId);
      if (!col) {
        throw new Error(`Unknown columnId in filter: ${f.columnId}`);
      }
      const clause = this.translateFilter(f, col);
      if (f.op === 'contains') {
        mustClauses.push(clause);
      } else {
        // Non-scoring filter context -> cached in ES bitset cache for sub-10ms repeats!
        filterClauses.push(clause);
      }
    }

    // 3. Multi-column sort + deterministic tie-breaker (`row_index`) required for search_after
    const sortClauses: Array<Record<string, unknown>> = [];
    for (const s of req.sort ?? []) {
      const col = colMap.get(s.columnId);
      if (!col) {
        throw new Error(`Unknown columnId in sort: ${s.columnId}`);
      }
      const field = col.esSlot ?? `overflow.${col.columnId}`;
      sortClauses.push({
        [field]: { order: s.direction, missing: '_last' },
      });
    }
    sortClauses.push({ row_index: { order: 'asc' } });

    const body: Record<string, unknown> = {
      size: req.size ?? 200,
      track_total_hits: true,
      _source: ['row_id', 'row_index', 'bucket_id'],
      query: {
        bool: {
          filter: filterClauses,
          ...(mustClauses.length > 0 ? { must: mustClauses } : {}),
        },
      },
      sort: sortClauses,
    };

    // 4. Deep pagination past 10,000 rows via Point in Time (PIT) + search_after (Edge Case #8)
    if (req.pitId) {
      body.pit = { id: req.pitId, keep_alive: '2m' };
    }
    if (req.searchAfter && req.searchAfter.length > 0) {
      body.search_after = req.searchAfter;
    }

    return {
      routing: req.sheetId,
      body,
    };
  }

  private translateFilter(
    f: ColumnFilter,
    col: SheetColumn
  ): Record<string, unknown> {
    const field = col.esSlot ?? `overflow.${col.columnId}`;

    switch (f.op) {
      case 'eq':
        return { term: { [field]: f.value } };
      case 'in':
        return {
          terms: { [field]: Array.isArray(f.value) ? f.value : [f.value] },
        };
      case 'contains': {
        // String slots have a `.text` subfield for full-text substring/token matching
        const textField =
          col.esSlot && col.dataType === 'string' ? `${field}.text` : field;
        return { match: { [textField]: String(f.value) } };
      }
      case 'gt':
      case 'gte':
      case 'lt':
      case 'lte':
        return { range: { [field]: { [f.op]: f.value } } };
      default:
        throw new Error(`Unsupported filter operator: ${String(f.op)}`);
    }
  }
}
