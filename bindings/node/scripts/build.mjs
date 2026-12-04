#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const release = process.argv.includes("--release");
const args = ["build"];
if (release) args.push("--release");

execFileSync("cargo", args, { cwd: here, stdio: "inherit" });

const profile = release ? "release" : "debug";
const targetDir = join(here, "target", profile);

let libName;
if (process.platform === "darwin") {
  libName = "librodedb_node.dylib";
} else if (process.platform === "win32") {
  libName = "rodedb_node.dll";
} else {
  libName = "librodedb_node.so";
}

const src = join(targetDir, libName);
if (!existsSync(src)) {
  throw new Error(`Expected native build artifact at ${src}`);
}

const dst = resolve(here, `rodedb.${process.platform}-${process.arch}.node`);
copyFileSync(src, dst);
console.log(`Built ${dst}`);
