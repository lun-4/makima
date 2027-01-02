// pack.mjs <file>..: puts files into ../dist as gzip, without a date, so that the same file is the
// same there. Then it writes down what they were built from, which build.rs compares.
// pack.mjs --current <part>: succeeds if that part does not have to be built again.
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";

const crate = dirname(dirname(fileURLToPath(import.meta.url)));
const PARTS = {
  core: {
    built: ["ukai-core.wasm"],
    // The manifest of the workspace has the features of what they depend on.
    sources: [
      "../Cargo.toml",
      ...["Cargo.toml", "Cargo.lock", "build.sh", "src"].map((file) => `../ukai-core-wasm/${file}`),
      ...["makima-client", "makima-domain", "makima-json", "makima-protocol", "ukai-core", "ukai-directory", "ukai-protocol"].flatMap(
        (name) => [`../${name}/Cargo.toml`, `../${name}/src`],
      ),
    ],
  },
  net: {
    built: ["net.js", "net.wasm"],
    sources: ["net/Cargo.toml", "net/Cargo.lock", "net/build.sh", "net/src"],
  },
  app: {
    built: ["index.html", "app.css", "app.js"],
    sources: ["app/package.json", "app/package-lock.json", "app/build.mjs", "app/tsconfig.json", "app/src"],
  },
};

const packed = (file) => `dist/${basename(file)}.gz`;
const sumsFile = (part) => join(crate, "dist", `${part}.sums`);

function files(path) {
  try {
    const entries = readdirSync(join(crate, path), { withFileTypes: true });
    return entries.flatMap((entry) => files(`${path}/${entry.name}`)).sort();
  } catch {
    return [path];
  }
}

function sums(part) {
  const { built, sources } = PARTS[part];
  const lines = [...built.map(packed), ...sources.flatMap(files)].map((path) => {
    const sum = createHash("sha256").update(readFileSync(join(crate, path))).digest("hex");
    return `${sum}  ${path}\n`;
  });
  return lines.join("");
}

export function pack(part, built) {
  mkdirSync(join(crate, "dist"), { recursive: true });
  for (const file of built) {
    writeFileSync(join(crate, packed(file)), gzipSync(readFileSync(file), { level: 9 }));
  }
  writeFileSync(sumsFile(part), sums(part));
}

function isCurrent(part) {
  try {
    return readFileSync(sumsFile(part), "utf8") === sums(part);
  } catch {
    return false;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [first, ...rest] = process.argv.slice(2);
  if (first === "--current") process.exitCode = isCurrent(rest[0]) ? 0 : 1;
  else {
    const part = Object.keys(PARTS).find((name) => PARTS[name].built.includes(basename(first)));
    pack(part, [first, ...rest]);
  }
}
