export type FilterOperator = 'eq' | 'contains' | 'gt' | 'gte' | 'lt' | 'lte' | 'in';

export interface ColumnFilter {
  columnId: string; // Logical column key (c1..cN), translated to ES slot by EsSlotQueryTranslator
  op: FilterOperator;
  value: string | number | boolean | Array<string | number>;
}

export interface ColumnSort {
  columnId: string;
  direction: 'asc' | 'desc';
}

export interface SheetSearchRequest {
  sheetId: string;
  q?: string; // Global full-text search across _all_text
  filters?: ColumnFilter[];
  sort?: ColumnSort[];
  size?: number;
  pitId?: string; // Point in Time ID for consistent deep pagination past 10k rows
  searchAfter?: Array<string | number>;
}

export interface SheetSearchHit {
  rowId: string;
  rowIndex: number;
  bucketId: number;
  sortValues: Array<string | number>;
}

export interface SheetSearchResponse {
  total: number;
  tookMs: number;
  pitId?: string;
  nextSearchAfter?: Array<string | number>;
  hits: SheetSearchHit[];
}
