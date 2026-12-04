#ifndef RODEDB_H
#define RODEDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handle to an open rodeDB Store instance. */
typedef struct RodeDbHandle RodeDbHandle;

/*
 * Return codes:
 *   0  -> success (output buffer, if any, contains UTF-8 JSON result)
 *  -1  -> error (out_ptr/err_ptr contains UTF-8 error message)
 *  -2  -> invalid arguments (e.g. NULL handle)
 *  -3  -> SSI transaction conflict (retryable)
 *
 * Every non-NULL buffer written to *out_ptr / *err_ptr MUST be freed with
 * rodedb_free_buf(ptr, len).
 */

/*
 * Opens or creates a rodeDB store.
 * config_json is UTF-8 JSON:
 *   {
 *     "dir": "/path/to/db",
 *     "memory_limit_bytes": 67108864,
 *     "checkpoint_wal_bytes": 16777216,
 *     "max_dirty_pages": 2048,
 *     "max_group_commit_batch": 256
 *   }
 * Only "dir" is required. Returns NULL on error (details in *err_ptr).
 */
RodeDbHandle *rodedb_open(
    const uint8_t *config_json_ptr,
    size_t config_json_len,
    uint8_t **err_ptr,
    size_t *err_len
);

/*
 * Drops any remaining open transactions, cleanly checkpoints and closes the
 * store, and frees the handle. Always consumes handle when non-NULL.
 */
int32_t rodedb_close(
    RodeDbHandle *handle,
    uint8_t **err_ptr,
    size_t *err_len
);

/* Executes a SQL DDL script (CREATE TABLE, ALTER TABLE ADD COLUMN, CREATE INDEX). */
int32_t rodedb_exec_ddl(
    RodeDbHandle *handle,
    const uint8_t *sql_ptr,
    size_t sql_len,
    uint8_t **err_ptr,
    size_t *err_len
);

/*
 * Executes a SQL query or DML statement inside an auto-retrying SSI transaction.
 * params_json is an optional UTF-8 JSON array (pass NULL / 0 for no params).
 * On success (0), *out_ptr contains JSON:
 *   {"columns":[...],"rows":[{...},...],"rows_affected":N,"plan":"...","seq":N}
 */
int32_t rodedb_query(
    RodeDbHandle *handle,
    const uint8_t *sql_ptr,
    size_t sql_len,
    const uint8_t *params_json_ptr,
    size_t params_json_len,
    uint8_t **out_ptr,
    size_t *out_len
);

/*
 * Starts an interactive SSI transaction (shadow == 0) or write-capable CoW
 * shadow overlay (shadow != 0). Writes the transaction ID to *tx_id_out.
 */
int32_t rodedb_tx_begin(
    RodeDbHandle *handle,
    uint32_t shadow,
    uint64_t *tx_id_out,
    uint8_t **err_ptr,
    size_t *err_len
);

/*
 * Executes a SQL query or DML statement inside an open transaction.
 * On success (0), *out_ptr contains JSON:
 *   {"columns":[...],"rows":[{...},...],"rows_affected":N,"plan":"..."}
 */
int32_t rodedb_tx_query(
    RodeDbHandle *handle,
    uint64_t tx_id,
    const uint8_t *sql_ptr,
    size_t sql_len,
    const uint8_t *params_json_ptr,
    size_t params_json_len,
    uint8_t **out_ptr,
    size_t *out_len
);

/*
 * Commits an open transaction, consuming tx_id.
 * Writes the commit sequence to *seq_out (if non-NULL).
 * Returns 0 on success, -3 on SSI OCC conflict (retryable), -1 on error.
 */
int32_t rodedb_tx_commit(
    RodeDbHandle *handle,
    uint64_t tx_id,
    uint64_t *seq_out,
    uint8_t **err_ptr,
    size_t *err_len
);

/* Rolls back and drops an open transaction. Idempotent if tx_id is already gone. */
int32_t rodedb_tx_rollback(
    RodeDbHandle *handle,
    uint64_t tx_id
);

/* Forces a CoW superblock checkpoint + WAL rotation. Writes seq to *seq_out. */
int32_t rodedb_checkpoint(
    RodeDbHandle *handle,
    uint64_t *seq_out,
    uint8_t **err_ptr,
    size_t *err_len
);

/* Returns storage engine and SIEVE buffer pool statistics as UTF-8 JSON. */
int32_t rodedb_stats(
    RodeDbHandle *handle,
    uint8_t **out_ptr,
    size_t *out_len
);

/* Frees a buffer allocated by any rodedb_* function. */
void rodedb_free_buf(uint8_t *ptr, size_t len);

#ifdef __cplusplus
}
#endif

#endif /* RODEDB_H */
