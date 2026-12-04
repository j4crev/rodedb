import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const mod = require("./index.cjs");

export const RodeDB = mod.RodeDB;
export const RodeTx = mod.RodeTx;
export const ConflictError = mod.ConflictError;
export default mod;
