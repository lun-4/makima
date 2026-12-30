// Bundles src/ and puts it into ../dist. `node build.mjs <dir>` writes the plain files there instead,
// with those of the other parts, for a look at them without makima.
import { copyFileSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import { build } from "esbuild";
import { pack } from "./pack.mjs";

const plain = process.argv[2];
const out = plain ?? "build";
await build({
  entryPoints: ["src/app.tsx"],
  outfile: join(out, "app.js"),
  bundle: true,
  minify: !plain,
  format: "esm",
  target: ["chrome120", "firefox120", "safari17"],
  external: ["./net.js"],
  define: { "process.env.NODE_ENV": '"production"' },
  legalComments: "none",
});
for (const file of ["index.html", "app.css"]) copyFileSync(join("src", file), join(out, file));
if (plain) {
  for (const file of ["ukai-core.wasm", "net.js", "net.wasm"]) {
    writeFileSync(join(out, file), gunzipSync(readFileSync(join("../dist", `${file}.gz`))));
  }
} else {
  pack("app", ["index.html", "app.css", "app.js"].map((file) => join(out, file)));
}
