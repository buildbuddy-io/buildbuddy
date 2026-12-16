import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import * as path from "path";

// browserifyPathPlugin remaps the nodejs "path" module to "path-browserify".
// This is needed for libsodium: https://github.com/evanw/esbuild/issues/1786
let browserifyPathPlugin = {
  name: "path-browserify",
  setup(build) {
    let entry = path.join(process.cwd(), "node_modules");
    // detect if we are building from buildbuddy-internal repo and
    // adjust 'node_modules' path accordingly
    if (!existsSync(entry)) {
      // WORKSPACE
      entry = path.join(process.cwd(), "external", "com_github_buildbuddy_io_buildbuddy", "node_modules");
      if (!existsSync(entry)) {
        // MODULE.bazel
        entry = path.join(
          process.cwd(),
          "external",
          "+git_repository+com_github_buildbuddy_io_buildbuddy",
          "node_modules"
        );
      }
    }
    build.onResolve({ filter: /^path$/ }, () => ({
      // Note: the plugin API currently doesn't have a way to just replace
      // require("path") with require("path-browserify"); we have to resolve the
      // import to an actual file path.
      path: entry + "/path-browserify/index.js",
    }));
  },
};

// In a local sandbox, esbuild follows node_modules symlinks out to the real
// execroot, so source maps name files like ../../(...)/execroot/_main/bazel-out/
// k8-opt/bin/node_modules/..., which depends on the sandbox layout and config
// name; remote execution gives plain ../node_modules/... paths. Rewrite to the
// latter so the bundle, and the app binary that embeds it, is reproducible.
const binRelative = (p) => p.match(/(?:^|\/)bazel-out\/[^/]+\/bin\/(.*)$/)?.[1];
let stableSourceMapPathsPlugin = {
  name: "stable-source-map-paths",
  setup(build) {
    const outdir = path.resolve(build.initialOptions.outdir || path.dirname(build.initialOptions.outfile));
    const outdirInBin = binRelative(outdir);
    if (outdirInBin === undefined) return;
    build.onEnd(() => {
      for (const f of readdirSync(outdir, { recursive: true })) {
        if (!f.endsWith(".map")) continue;
        const mapPath = path.join(outdir, f);
        const map = JSON.parse(readFileSync(mapPath, "utf8"));
        map.sources = map.sources.map((s) => {
          const inBin = binRelative(path.resolve(path.dirname(mapPath), s));
          return inBin === undefined ? s : path.relative(path.dirname(path.join(outdirInBin, f)), inBin);
        });
        writeFileSync(mapPath, JSON.stringify(map));
      }
    });
  },
};

export default {
  resolveExtensions: [".mjs", ".js"],
  loader: {
    ".ttf": "binary",
    ".css": "binary",
  },
  plugins: [browserifyPathPlugin, stableSourceMapPathsPlugin],
};
