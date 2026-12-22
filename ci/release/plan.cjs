// Read-only Release Please source for a local checkout. No API client or credentials.
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { existsSync, readFileSync, writeFileSync } = require("node:fs");
const { propose } = require("./pins.cjs");
const native = require("./native.json");

const read = (path) => readFileSync(path, "utf8");
const git = (...args) => execFileSync("git", args, { encoding: "utf8", maxBuffer: 32 * 1024 * 1024 });

function history() {
  assert.equal(git("rev-parse", "--is-shallow-repository").trim(), "false", "Fetch full history and tags");
  // Keep branch work ahead of the release boundary even if it predates a
  // merge from main. Walking only HEAD's first parent loses those main tags.
  const main = git("rev-parse", "--revs-only", "refs/remotes/origin/main").trim() || "HEAD";
  const base = git("merge-base", main, "HEAD").trim();
  const log = (...args) => git("log", "--no-renames", "--name-only", "--format=%x00%H%x00%B%x00", ...args);
  const records = (log("--no-merges", base + "..HEAD") + log("--first-parent", base)).split("\0");
  const commits = [];
  for (let i = 1; i < records.length; i += 3) {
    const files = records[i + 2].trim().split("\n").filter(Boolean);
    commits.push({ sha: records[i], message: records[i + 1].trim(), files });
  }
  const refs = git(
    "for-each-ref",
    "--merged=HEAD",
    "--format=%(refname:short) %(objectname) %(*objectname)",
    "refs/tags",
  );
  const tags = refs
    .trim()
    .split("\n")
    .map((line) => {
      const [name, object, peeled] = line.split(" ");
      return { name, sha: peeled || object };
    });
  return { commits, tags };
}

function source({ commits, tags }) {
  const shas = new Set(commits.map((commit) => commit.sha));
  const config = JSON.parse(read("release-please-config.json"));
  const versions = JSON.parse(read(".release-please-manifest.json"));
  for (const [path, group] of Object.entries(native)) {
    versions[path] ??= group.version;
    config.packages[path] = {
      component: group.component,
      "release-type": "simple",
      "bump-minor-pre-major": true,
      "extra-files": group.manifests.map((file) => ({
        type: "toml",
        path: file,
        jsonpath: "$.package.version",
      })),
    };
  }
  return {
    repository: { owner: "nominal-io", repo: "nominal-client", defaultBranch: "main" },
    async getFileJson(path) {
      return structuredClone(path === "release-please-config.json" ? config : versions);
    },
    async getFileContentsOnBranch(path) {
      return { parsedContent: read(path) };
    },
    // The Python SDK and extensions carry their versions in pyproject.toml.
    async findFilesByFilenameAndRef() {
      return [];
    },
    async *mergeCommitIterator() {
      yield* commits;
    },
    async *releaseIterator() {},
    async *tagIterator() {
      // Imported versions have no tag in this repository. Use the import commits
      // only for those versions. Real tags below take precedence.
      for (const { component, version, sha } of Object.values(native)) {
        const name = component + "-v" + version;
        if (!tags.some((tag) => tag.name === name)) {
          assert(shas.has(sha), "Missing import commit for " + component);
          yield { name, sha };
        }
      }
      yield* tags.filter((tag) => shas.has(tag.sha));
    },
  };
}

async function plan(inputs) {
  const pr = await propose(source(inputs));
  if (!pr) return;
  const changes = new Map();
  for (const { path, updater, createIfMissing } of pr.updates) {
    assert(!path.startsWith("/") && !path.split("/").includes(".."), "Unexpected update path " + path);
    if (!existsSync(path) && !createIfMissing) {
      assert(!path.endsWith(".toml"), "Missing manifest " + path);
      continue;
    }
    const original = existsSync(path) ? read(path) : "";
    const updated = updater.updateContent(original);
    if (updated !== original) changes.set(path, updated);
  }
  return { body: pr.body.toString(), changes };
}

async function main() {
  const result = await plan(history());
  if (!result) return console.log("No proposed releases.");
  console.log(result.body);
  if (process.argv.includes("--write")) {
    assert(!git("status", "--porcelain").trim(), "Rehearse only in a clean disposable checkout");
    for (const [path, text] of result.changes) writeFileSync(path, text);
  }
}

module.exports = { plan };
if (require.main === module) main();
