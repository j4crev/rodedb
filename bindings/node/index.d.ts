export type JsonValue =
  | null
  | boolean
  | number
  | string
  | JsonValue[]
  | { [key: string]: JsonValue };

export interface OpenOptions {
  /** SIEVE page cache memory budget in bytes (default: 64 MiB). */
  memoryLimitBytes?: number;
  /** WAL size threshold for automatic CoW superblock checkpointing in bytes (default: 16 MiB). */
  checkpointWalBytes?: number;
  /** Maximum dirty pages buffered before spilling to `data.rode`. */
  maxDirtyPages?: number;
  /** Maximum concurrent commits coalesced into one WAL fsync (default: 256). */
  maxGroupCommitBatch?: number;
}

export interface QueryResult<TRow = Record<string, JsonValue>> {
  columns: string[];
  rows: TRow[];
  rowsAffected: number;
  plan: string;
  seq?: number;
}

export interface CacheStats {
  hits: number;
  misses: number;
  evictions: number;
  entries: number;
  capacity: number;
}

export interface EngineStats {
  committedSeq: number;
  checkpointGen: number;
  durableCheckpointSeq: number;
  entryCount: number;
  nextPageId: number;
  freePages: number;
  pendingRetirePages: number;
  activeSnapshots: number;
  dirtyPages: number;
  cache: CacheStats;
}

export class ConflictError extends Error {
  constructor(message: string);
}

export class RodeTx {
  query<TRow = Record<string, JsonValue>>(sql: string, params?: JsonValue[]): QueryResult<TRow>;
  exec(sql: string, params?: JsonValue[]): QueryResult;
  commit(): number;
  rollback(): void;
  [Symbol.dispose](): void;
}

export class RodeDB {
  static open(dir: string, options?: OpenOptions): RodeDB;
  execDdl(sql: string): void;
  query<TRow = Record<string, JsonValue>>(sql: string, params?: JsonValue[]): QueryResult<TRow>;
  exec(sql: string, params?: JsonValue[]): QueryResult;
  queryAsync<TRow = Record<string, JsonValue>>(
    sql: string,
    params?: JsonValue[],
  ): Promise<QueryResult<TRow>>;
  execAsync(sql: string, params?: JsonValue[]): Promise<QueryResult>;
  begin(): RodeTx;
  beginShadow(): RodeTx;
  tx<T>(fn: (tx: RodeTx) => T, options?: { maxRetries?: number }): T;
  checkpoint(): number;
  stats(): EngineStats;
  close(): void;
  [Symbol.dispose](): void;
}
