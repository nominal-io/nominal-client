// Release Please supplies the component tags. Only committed versions can select builds.
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { appendFileSync, readFileSync } = require("node:fs");
const { GitHub, Manifest } = require("release-please");
const native = require("./native.json");

const file = ".release-please-manifest.json";
const repo = "nominal-io/nominal-client";

async function candidates(sha, pr, before, after) {
  assert.equal(pr.base.repo.full_name, repo);
  assert.equal(pr.base.ref, "main");
  assert.equal(pr.head.repo.full_name, repo);
  assert.equal(pr.head.ref, "release-please--branches--main");
  assert(pr.merged_at && pr.merge_commit_sha === sha, "Expected the merged release PR at this SHA");

  const config = structuredClone(require("../../release-please-config.json"));
  // The live config stays Python-only until cutover.
  for (const [path, group] of Object.entries(native)) {
    config.packages[path] = { component: group.component, "release-type": "simple" };
  }
  const selected = {};
  for (const path of new Set([...Object.keys(before), ...Object.keys(after)])) {
    assert(Object.hasOwn(config.packages, path) && Object.hasOwn(after, path), "Unknown or removed package: " + path);
    const old = before[path] ?? native[path]?.version;
    const version = after[path];
    if (old === version) continue;
    assert.match(version, /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/);
    assert(old && version.localeCompare(old, "en", { numeric: true }) > 0, "Expected a version increase");
    selected[path] = version;
  }
  assert(Object.keys(selected).length, "No committed release");

  const client = await GitHub.create({
    owner: "nominal-io", repo: "nominal-client", defaultBranch: "main",
    fetch: () => assert.fail("Unexpected GitHub request"),
  });
  client.getFileJson = async (path) => path === file ? after : config;
  // Never discover other pending releases on a moving main branch.
  client.pullRequestIterator = async function* () {
    yield {
      number: pr.number, title: pr.title, body: pr.body, sha,
      labels: pr.labels.map(({ name }) => name), headBranchName: pr.head.ref,
    };
  };
  const manifest = await Manifest.fromManifest(client, "main");
  const releases = await manifest.buildReleases();
  assert.equal(releases.length, Object.keys(selected).length, "Missing or extra release");
  assert.deepEqual(Object.fromEntries(releases.map(r => [r.path, r.tag.version.toString()])), selected);
  return selected;
}

module.exports = { candidates };

if (require.main === module) {
  const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
  const sha = git("rev-parse", "HEAD");
  assert.equal(sha, process.env.GITHUB_SHA);
  const before = JSON.parse(git("show", "HEAD^:" + file));
  const after = JSON.parse(readFileSync(file));
  candidates(sha, JSON.parse(readFileSync(0)), before, after).then(batch =>
    appendFileSync(process.env.GITHUB_OUTPUT, "batch=" + JSON.stringify(batch) + "\n")
  );
}
