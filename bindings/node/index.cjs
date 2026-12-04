"use strict";

const { existsSync } = require("node:fs");
const { join } = require("node:path");

function loadNative() {
  const candidates = [
    join(__dirname, `rodedb.${process.platform}-${process.arch}.node`),
    join(__dirname, "rodedb.node"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return require(candidate);
    }
  }
  throw new Error(
    `rodeDB native addon not found (checked: ${candidates.join(", ")}). Run "npm run build" in bindings/node first.`
  );
}

const native = loadNative();

class ConflictError extends Error {
  constructor(message) {
    super(message);
    this.name = "ConflictError";
  }
}

function wrapError(err) {
  if (err && typeof err.message === "string" && err.message.startsWith("RODEDB_CONFLICT:")) {
    return new ConflictError(err.message.slice("RODEDB_CONFLICT:".length).trim());
  }
  return err;
}

class RodeTx {
  #inner;
  #txId;
  #closed = false;

  constructor(inner, txId) {
    this.#inner = inner;
    this.#txId = txId;
  }

  query(sql, params) {
    if (this.#closed) {
      throw new Error("transaction is closed");
    }
    try {
      return this.#inner.txQuery(this.#txId, sql, params ?? null);
    } catch (err) {
      throw wrapError(err);
    }
  }

  exec(sql, params) {
    return this.query(sql, params);
  }

  commit() {
    if (this.#closed) {
      throw new Error("transaction is closed");
    }
    this.#closed = true;
    try {
      return this.#inner.txCommit(this.#txId);
    } catch (err) {
      throw wrapError(err);
    }
  }

  rollback() {
    if (this.#closed) return;
    this.#closed = true;
    this.#inner.txRollback(this.#txId);
  }

  [Symbol.dispose]() {
    this.rollback();
  }
}

class RodeDB {
  #inner;

  constructor(inner) {
    this.#inner = inner;
  }

  static open(dir, options) {
    return new RodeDB(native.NativeRodeDb.open(dir, options ?? null));
  }

  execDdl(sql) {
    try {
      return this.#inner.execDdl(sql);
    } catch (err) {
      throw wrapError(err);
    }
  }

  query(sql, params) {
    try {
      return this.#inner.query(sql, params ?? null);
    } catch (err) {
      throw wrapError(err);
    }
  }

  exec(sql, params) {
    return this.query(sql, params);
  }

  async queryAsync(sql, params) {
    try {
      return await this.#inner.queryAsync(sql, params ?? null);
    } catch (err) {
      throw wrapError(err);
    }
  }

  async execAsync(sql, params) {
    return this.queryAsync(sql, params);
  }

  begin() {
    return new RodeTx(this.#inner, this.#inner.txBegin(false));
  }

  beginShadow() {
    return new RodeTx(this.#inner, this.#inner.txBegin(true));
  }

  tx(fn, options = {}) {
    const maxRetries = options.maxRetries ?? 16;
    for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
      const handle = this.begin();
      let result;
      try {
        result = fn(handle);
      } catch (err) {
        handle.rollback();
        throw err;
      }
      try {
        handle.commit();
        return result;
      } catch (err) {
        if (err instanceof ConflictError && attempt < maxRetries) {
          continue;
        }
        throw err;
      }
    }
    throw new ConflictError("transaction exceeded max OCC retries");
  }

  checkpoint() {
    return this.#inner.checkpoint();
  }

  stats() {
    return this.#inner.stats();
  }

  close() {
    return this.#inner.close();
  }

  [Symbol.dispose]() {
    this.close();
  }
}

module.exports = { RodeDB, RodeTx, ConflictError };
