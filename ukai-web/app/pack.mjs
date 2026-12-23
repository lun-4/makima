// pack.mjs <file>..: puts files into ../dist as gzip, without a date, so that the same file is the
// same there. Then it writes down what they were built from, which a test in Rust compares.
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { basename, dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";

const crate = dirname(dirname(fileURLToPath(import.meta.url)));
const dist = join(crate, "dist");
const SOURCES = {
  net: ["net/Cargo.toml", "net/Cargo.lock", "net/build.sh", "net/src"],
  app: ["app/package.json", "app/package-lock.json", "app/build.mjs", "app/tsconfig.json", "app/src"],
};

function files(path) {
  try {
    const entries = readdirSync(join(crate, path), { withFileTypes: true });
    return entries.flatMap((entry) => files(`${path}/${entry.name}`)).sort();
  } catch {
    return [path];
  }
}

export function pack(part, built) {
  mkdirSync(dist, { recursive: true });
  const lines = [];
  const note = (path) => {
    const sum = createHash("sha256").update(readFileSync(path)).digest("hex");
    lines.push(`${sum}  ${relative(crate, path)}`);
  };
  for (const file of built) {
    const packed = join(dist, `${basename(file)}.gz`);
    writeFileSync(packed, gzipSync(readFileSync(file), { level: 9 }));
    note(packed);
  }
  for (const file of SOURCES[part].flatMap(files)) note(join(crate, file));
  writeFileSync(join(dist, `${part}.sums`), lines.join("\n") + "\n");
}

if (process.argv[1] === fileURLToPath(import.meta.url)) pack("net", process.argv.slice(2));
