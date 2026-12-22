const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { plan } = require("./plan.cjs");
const native = require("./native.json");
const config = require("../../release-please-config.json");
const current = {
  ...Object.fromEntries(Object.entries(native).map(([path, group]) => [path, group.version])),
  ...require("../../.release-please-manifest.json"),
};

const manifest = ".release-please-manifest.json";
const prior = { sha: "a".repeat(40), message: "chore: release main", files: [manifest] };
const streaming = "streaming/nominal-streaming/src/lib.rs";
const video = "video/src/lib.rs";
const fix = (path) => ({
  sha: "b".repeat(40),
  message: "fix: reconnect",
  files: [path, "Cargo.lock", "uv.lock"],
});

function snapshot(versions, ...changes) {
  const tags = Object.entries(versions).map(([path, version]) => {
    const { component } = config.packages[path] ?? native[path];
    return { name: (component ? component + "-" : "") + "v" + version, sha: prior.sha };
  });
  return { commits: [...changes, prior], tags };
}

// Fixed release train. A new release in the checkout must not change these expectations.
const versions = { ".": "1.2.3", streaming: "0.12.1", video: "0.2.3", "rust/client": "0.8.2" };
const fixture = {
  [manifest]: JSON.stringify(versions),
  "release-please-config.json": JSON.stringify({ ...config, packages: { ".": config.packages["."] } }),
  "pyproject.toml": `[project]
version = "1.2.3"
dependencies = [
  "nominal-streaming==0.12.1",
]
[project.optional-dependencies]
video = [
  "nominal-video==0.2.3",
]
`,
  "Cargo.toml": `[workspace.dependencies]
nominal = { path = "rust/client/nominal", version = "0.8.2" }
nominal-streaming = { path = "streaming/nominal-streaming", version = "0.12.1" }
`,
};
for (const [path, { manifests }] of Object.entries(native)) {
  for (const file of manifests)
    fixture[path + "/" + file] = '[package]\nversion = "' + versions[path] + '"\n';
}

async function preview(files, ...changes) {
  const result = await plan(snapshot(JSON.parse(files[manifest]), ...changes), (path) => files[path]);
  if (!result) return;
  return Object.fromEntries([...result.changes].map(([path, { content }]) => [path, content]));
}

test("both providers bump consumers once and the next cycle starts at the new tags", async () => {
  const fixes = [
    fix(streaming),
    { ...fix(video), sha: "c".repeat(40) },
    { ...fix(streaming), sha: "d".repeat(40) },
  ];
  const first = await preview(fixture, ...fixes);
  assert.deepEqual(await preview(fixture, ...fixes), first);
  assert.deepEqual(JSON.parse(first[manifest]), {
    ".": "1.2.4",
    streaming: "0.12.2",
    video: "0.2.4",
    "rust/client": "0.8.3",
  });
  assert.equal(first["CHANGELOG.md"].match(/^\* nominal-streaming 0\.12\.2$/gm)?.length, 1);
  assert.match(first["CHANGELOG.md"], /^\* nominal-video 0\.2\.4$/m);
  const released = { ...fixture, ...first };
  assert.equal(await preview(released), undefined);
  const second = await preview(released, fix(streaming));
  assert.deepEqual(JSON.parse(second[manifest]), {
    ".": "1.2.5",
    streaming: "0.12.3",
    video: "0.2.4",
    "rust/client": "0.8.4",
  });
  assert.match(second["Cargo.toml"], /^nominal-streaming = .*version = "=0\.12\.3"/m);
  assert.match(second["Cargo.toml"], /^nominal = .*version = "=0\.8\.4"/m);
  assert(second["streaming/CHANGELOG.md"].includes("/compare/streaming-v0.12.2...streaming-v0.12.3)"));
});

test("a pending feature survives adoption across the Python directory move", async () => {
  for (const path of ["nominal/core/video.py", "python/nominal/core/video.py"]) {
    const batch = await preview(fixture, fix(video), {
      ...fix(path),
      sha: "c".repeat(40),
      message: "feat: migrate videos",
    });
    assert.equal(JSON.parse(batch[manifest])["."], "1.3.0");
    assert.match(batch["CHANGELOG.md"], /migrate videos/);
    assert(!batch["Cargo.toml"]);
  }
});

test("a breaking streaming update reaches the binding and both SDKs", async () => {
  const batch = await preview(fixture, { ...fix(streaming), message: "fix!: change frames" });
  for (const path of native.streaming.manifests) {
    assert.match(batch["streaming/" + path], /^version = "0\.13\.0"$/m);
  }
  assert.match(batch["Cargo.toml"], /^nominal-streaming = .*version = "=0\.13\.0"/m);
  assert.match(batch["pyproject.toml"], /nominal-streaming==0\.13\.0/);
  assert(!batch["video/Cargo.toml"]);
});

test("the current workspace preserves Python markers, extras, extension floors and inherited Cargo pins", async () => {
  const { changes } = await plan(snapshot(current, fix(streaming), { ...fix(video), sha: "c".repeat(40) }));
  const next = JSON.parse(changes.get(manifest).content);
  const original = readFileSync("pyproject.toml", "utf8");
  assert.equal(
    changes.get("pyproject.toml").content,
    original
      .replace('version = "' + current["."] + '"', 'version = "' + next["."] + '"')
      .replace("nominal-streaming==" + current.streaming, "nominal-streaming==" + next.streaming)
      .replace("nominal-video==" + current.video, "nominal-video==" + next.video),
  );
  assert(![...changes.keys()].some((path) => path.startsWith("python/packages/")));
  for (const [path, name] of [
    ["streaming/py-nominal-streaming", "nominal-streaming"],
    ["rust/client/nominal", "nominal-streaming"],
    ["rust/client/nominal-cli", "nominal"],
  ]) {
    assert(changes.get(path + "/Cargo.toml").content.includes(name + " = { workspace = true"));
  }
});

test("Rust and Python extensions release independently of the Python SDK", async () => {
  for (const [group, file] of [
    ["rust/client", "nominal/src/lib.rs"],
    ["python/packages/nominal-ibis", "pyproject.toml"],
    ["python/packages/nominal-tdms", "pyproject.toml"],
  ]) {
    const { changes } = await plan(snapshot(current, fix(group + "/" + file)));
    assert(!changes.has("pyproject.toml"));
    assert(changes.has(group + "/CHANGELOG.md"));
  }
});

test("only root files shipped with the SDK trigger a release", async () => {
  for (const path of ["README.md", "LICENSE", "NOTICE"]) {
    assert((await preview(fixture, fix(path)))["pyproject.toml"]);
  }
  assert.equal(await preview(fixture, fix("uv.lock")), undefined);
  assert.equal(await preview(fixture, fix("Cargo.toml")), undefined);
  assert.equal(await preview(fixture, { ...fix(streaming), message: "chore: reformat" }), undefined);
});

test("first native comparisons start at the import commits in both the proposal and changelogs", async () => {
  const input = snapshot({ ".": versions["."] }, fix(streaming), { ...fix(video), sha: "c".repeat(40) });
  for (const { sha } of Object.values(native)) input.commits.push({ ...prior, sha });

  const { body, changes } = await plan(input, (path) => fixture[path]);
  const next = JSON.parse(changes.get(manifest).content);
  for (const [path, { component, sha }] of Object.entries(native)) {
    const link = `/compare/${sha}...${component}-v${next[path]})`;
    assert(body.includes(link), link);
    assert(changes.get(path + "/CHANGELOG.md").content.includes(link), link);
  }
  assert(body.includes("/compare/v1.2.3...v1.2.4)"));
});

test("real tags take precedence over native import boundaries", async () => {
  const input = snapshot(versions, fix(streaming));
  input.tags.find((t) => t.name.startsWith("streaming-v")).sha = input.commits[0].sha;
  assert.equal(await plan(input, (path) => fixture[path]), undefined);
  const imported = { ...fixture, [manifest]: JSON.stringify({ ".": versions["."] }) };
  await assert.rejects(
    plan({ ...input, tags: [] }, (path) => imported[path]),
    /Missing import commit/,
  );
});

test("a release tagged only on the merge's second parent cannot replay shipped fixes", async () => {
  const input = snapshot(versions, fix(streaming));
  input.tags.find((tag) => tag.name.startsWith("streaming-v")).sha = "e".repeat(40);
  assert.equal(await plan(input, (path) => fixture[path]), undefined);
});

test("adoption refuses stale or ambiguous requirements before writing a proposal", async () => {
  const stale = fixture["Cargo.toml"].replace("0.12.1", "0.12.0");
  await assert.rejects(preview({ ...fixture, "Cargo.toml": stale }, fix(streaming)), /Stale requirement/);
  const duplicate =
    fixture["pyproject.toml"] + '[dependency-groups]\ndev = [\n  "nominal-video==0.2.3",\n]\n';
  await assert.rejects(
    preview({ ...fixture, "pyproject.toml": duplicate }, fix(video)),
    /Expected one exact/,
  );
});

test("only the merged rolling PR and its committed versions select distributions", async () => {
  const { candidates } = require("./candidates.cjs");
  const sha = "d".repeat(40);
  const repo = { full_name: "nominal-io/nominal-client" };
  for (const [paths, expected] of [
    [[streaming, video], { ".": "1.2.4", streaming: "0.12.2", video: "0.2.4", "rust/client": "0.8.3" }],
    [["python/nominal/client.py"], { ".": "1.2.4" }],
  ]) {
    const result = await plan(snapshot(versions, ...paths.map(fix)), path => fixture[path]);
    const after = JSON.parse(result.changes.get(manifest).content);
    const merged = {
      base: { repo, ref: "main" }, head: { repo, ref: "release-please--branches--main" },
      title: "chore: release main", body: result.body, labels: [{ name: "autorelease: pending" }],
      number: 1, merged_at: "2026-12-22", merge_commit_sha: sha,
    };
    assert.deepEqual(await candidates(sha, merged, versions, after), expected);
    await assert.rejects(candidates(prior.sha, merged, versions, after), /merged release/);
    await assert.rejects(candidates(sha, { ...merged, labels: [] }, versions, after), /Missing/);
    await assert.rejects(candidates(sha, { ...merged, body: result.body.replaceAll("1.2.4", "1.2.9") }, versions, after));
    await assert.rejects(candidates(sha, merged, versions, versions), /No committed/);
  }
});
