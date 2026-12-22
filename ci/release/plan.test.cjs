const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { plan } = require("./plan.cjs");
const native = require("./native.json");
const versions = require("../../.release-please-manifest.json");
const { packages } = require("../../release-please-config.json");

// Use the real manifests and one synthetic prior release for the Python packages.
const base = "a".repeat(40);
const tags = Object.entries(packages).map(([path, { component }]) => ({
  name: (component ? component + "-" : "") + "v" + versions[path],
  sha: base,
}));
const imports = Object.values(native).map(({ sha, manifests }) => ({
  sha,
  message: "chore: import native sources",
  files: manifests,
}));
const prior = { sha: base, message: "chore: release main", files: [".release-please-manifest.json"] };
const streaming = "streaming/nominal-streaming/src/lib.rs";
const video = "video/src/lib.rs";

function preview(...changes) {
  const commits = changes.map(([message, ...files], i) => ({
    message,
    files,
    sha: i.toString(16).padStart(40, "b"),
  }));
  return plan({ commits: [...commits, ...imports, prior], tags });
}

test("both providers update Python once and leave extension floors alone", async () => {
  const fixes = [
    ["fix: reconnect", streaming, "Cargo.lock"],
    ["fix: retry writes", streaming],
    ["fix: restore frames", video, "uv.lock"],
  ];
  const batch = await preview(...fixes);
  assert.deepEqual(await preview(...fixes), batch);
  const next = JSON.parse(batch.changes.get(".release-please-manifest.json"));
  const [major, minor, patch] = versions["."].split(".").map(Number);
  assert.deepEqual(next, {
    ...versions,
    ".": [major, minor, patch + 1].join("."),
    streaming: "0.12.2",
    video: "0.2.4",
    "rust/client": "0.8.3",
  });
  const original = readFileSync("pyproject.toml", "utf8");
  assert.equal(
    batch.changes.get("pyproject.toml"),
    original
      .replace('version = "' + versions["."] + '"', 'version = "' + next["."] + '"')
      .replace("nominal-streaming==0.12.1", "nominal-streaming==0.12.2")
      .replace("nominal-video==0.2.3", "nominal-video==0.2.4"),
  );
  assert.equal(batch.changes.get("CHANGELOG.md").match(/^\* nominal-streaming 0\.12\.2$/gm)?.length, 1);
  assert.match(batch.changes.get("CHANGELOG.md"), /^\* nominal-video 0\.2\.4$/m);
  assert(![...batch.changes.keys()].some((path) => path.startsWith("python/packages/")));
});

test("a pending Python feature survives adoption across the directory move", async () => {
  const [major, minor] = versions["."].split(".").map(Number);
  for (const path of ["nominal/core/video.py", "python/nominal/core/video.py"]) {
    const { changes } = await preview(["fix: reconnect", video], ["feat: migrate videos", path]);
    const next = JSON.parse(changes.get(".release-please-manifest.json"));
    assert.equal(next["."], [major, minor + 1, 0].join("."));
    assert.match(changes.get("CHANGELOG.md"), /migrate videos/);
    assert(!changes.has("Cargo.toml"));
  }
});

test("breaking streaming releases keep both bindings and both Rust consumers aligned", async () => {
  const { changes } = await preview(["fix!: change frames", streaming]);
  for (const member of ["nominal-streaming", "py-nominal-streaming"]) {
    assert.match(changes.get("streaming/" + member + "/Cargo.toml"), /^version = "0\.13\.0"$/m);
  }
  for (const member of ["nominal", "nominal-cli"]) {
    assert.match(changes.get("rust/client/" + member + "/Cargo.toml"), /^version = "0\.8\.3"$/m);
  }
  assert.match(changes.get("Cargo.toml"), /^nominal-streaming = .*version = "=0\.13\.0"/m);
  assert.match(changes.get("Cargo.toml"), /^nominal = .*version = "=0\.8\.3"/m);
  assert.match(changes.get("pyproject.toml"), /nominal-streaming==0\.13\.0;/);
  assert(!changes.has("video/Cargo.toml"));
  for (const [path, name] of [
    ["streaming/py-nominal-streaming", "nominal-streaming"],
    ["rust/client/nominal", "nominal-streaming"],
    ["rust/client/nominal-cli", "nominal"],
  ]) {
    assert(changes.get(path + "/Cargo.toml").includes(name + " = { workspace = true"));
  }
});

test("root metadata shipped in the Python distribution counts as a package change", async () => {
  for (const path of ["README.md", "LICENSE", "NOTICE"]) {
    const { changes } = await preview(["fix: correct attribution", path]);
    assert(changes.has("pyproject.toml"));
    assert.match(changes.get("CHANGELOG.md"), /correct attribution/);
  }
});

test("an unrelated root file cannot turn a package fix into a Python release", async () => {
  for (const path of [
    "rust/client/nominal",
    "python/packages/nominal-ibis",
    "python/packages/nominal-tdms",
  ]) {
    const { changes } = await preview([
      "fix: retry requests",
      path + (path.startsWith("rust/") ? "/src/lib.rs" : "/pyproject.toml"),
      "Cargo.lock",
      "uv.lock",
    ]);
    assert(changes.has(path.startsWith("rust/") ? "rust/client/CHANGELOG.md" : path + "/CHANGELOG.md"));
    assert(!changes.has("pyproject.toml"));
  }
  assert.equal(await preview(["fix: refresh", "Cargo.lock", "uv.lock"]), undefined);
  assert.equal(await preview(["fix: update dependency", "Cargo.toml"]), undefined);
  assert.equal(await preview(["chore: reformat", streaming]), undefined);
});

test("a repository tag supersedes the native import boundary", async () => {
  const fix = { sha: "d".repeat(40), message: "fix: reconnect", files: [streaming] };
  const commits = [fix, ...imports, prior];
  const tag = { name: "streaming-v" + native.streaming.version, sha: fix.sha };
  assert.equal(await plan({ commits, tags: [tag, ...tags] }), undefined);
  await assert.rejects(plan({ commits: [fix, prior], tags }), /Missing import commit/);
});
