// Read-only release planning. The checkout is the immutable input to both Release Please passes.
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { existsSync, readFileSync, writeFileSync } = require("node:fs");
const { Errors, GitHub } = require("release-please");
const { propose } = require("./pins.cjs");
const native = require("./native.json");

const read = (path) => (existsSync(path) ? readFileSync(path, "utf8") : undefined);
const git = (...args) => execFileSync("git", args, { encoding: "utf8", maxBuffer: 32 * 1024 * 1024 });

function history() {
  // Release Please queries a moving branch ref for history. The PR merge commit's
  // first-parent diff is the squash diff. On main use the actual committed subject.
  const records = git(
    "log",
    "--first-parent",
    "--diff-merges=first-parent",
    "--no-renames",
    "--name-only",
    "--format=%x00%H%x00%B%x00",
    "HEAD",
  ).split("\0");
  const commits = [];
  for (let i = 1; i < records.length; i += 3) {
    commits.push({
      sha: records[i],
      message: records[i + 1].trim(),
      files: records[i + 2].trim().split("\n").filter(Boolean),
    });
  }
  if (process.env.GITHUB_EVENT_NAME === "pull_request") {
    assert(process.env.PR_TITLE, "Missing squash title");
    commits[0].message = process.env.PR_TITLE;
  }
  const tags = git(
    "for-each-ref",
    "--merged=HEAD",
    "--format=%(refname:strip=2) %(objectname) %(*objectname)",
    "refs/tags",
  )
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const [name, object, peeled] = line.split(" ");
      return { name, sha: peeled || object };
    });
  return { commits, tags };
}

async function plan({ commits, tags }, file = read) {
  const config = JSON.parse(file("release-please-config.json"));
  const versions = JSON.parse(file(".release-please-manifest.json"));
  // A merge can make tags reachable through its second parent. Release Please
  // can only stop at tags present in the same first-parent history it reads.
  const historyShas = new Set(commits.map((commit) => commit.sha));
  const boundaries = tags.filter((tag) => historyShas.has(tag.sha));
  const imports = [];
  // Move the native groups into the standard config and manifest at cutover.
  // Delete the import boundaries once each group has a real release tag.
  for (const [path, group] of Object.entries(native)) {
    versions[path] ??= group.version;
    config.packages[path] = {
      component: group.component,
      "release-type": "simple",
      "bump-minor-pre-major": true,
      "extra-files": group.manifests.map((path) => ({ type: "toml", path, jsonpath: "$.package.version" })),
    };
    const name = group.component + "-v" + group.version;
    if (versions[path] === group.version && !tags.some((tag) => tag.name === name)) {
      assert(historyShas.has(group.sha), "Missing import commit for " + path);
      imports.push({ path, name, sha: group.sha });
    }
  }

  // Use the public change builder with checkout reads. No token or network access.
  const client = await GitHub.create({
    owner: "nominal-io",
    repo: "nominal-client",
    defaultBranch: "main",
    fetch: () => assert.fail("Unexpected GitHub request during rehearsal"),
  });
  Object.assign(client, {
    async getFileJson(path) {
      return structuredClone(path === "release-please-config.json" ? config : versions);
    },
    async getFileContentsOnBranch(path) {
      const text = file(path);
      if (text === undefined) {
        assert(!path.endsWith(".toml"), "Missing manifest " + path);
        throw new Errors.FileNotFoundError(path);
      }
      return { parsedContent: text, content: Buffer.from(text).toString("base64") };
    },
    // All Python packages declare their versions in pyproject.toml.
    async findFilesByFilenameAndRef() {
      return [];
    },
    async *mergeCommitIterator() {
      yield* commits;
    },
    async *releaseIterator() {},
    async *tagIterator() {
      yield* boundaries;
      yield* imports;
    },
  });
  const pr = await propose(client);
  if (!pr) return;
  const changes = await client.buildChangeSet(pr.updates, commits[0].sha);
  let body = pr.body.toString();
  // Release Please needs a versioned tag for history, but only its import SHA exists on GitHub.
  for (const { path, name, sha } of imports) {
    const changelog = changes.get(path + "/CHANGELOG.md");
    if (!changelog) continue;
    const from = `/compare/${name}...`;
    const to = `/compare/${sha}...`;
    body = body.replace(from, to);
    changelog.content = changelog.content.replace(from, to);
  }
  return { body, changes, title: pr.title.toString(), branch: pr.headRefName, labels: pr.labels };
}

async function rehearse() {
  assert.equal(git("rev-parse", "HEAD").trim(), process.env.GITHUB_SHA, "Expected the workflow revision");
  assert(!git("status", "--porcelain").trim(), "Expected a clean disposable checkout");
  const result = await plan(history());
  if (!result) return console.log("No proposed releases.");
  console.log(result.body);
  for (const [path, { content }] of result.changes) {
    assert(!path.startsWith("/") && !path.split("/").includes(".."), "Unexpected update path " + path);
    writeFileSync(path, content);
  }
  const { changes, ...proposal } = result;
  writeFileSync(process.env.PROPOSAL_FILE, JSON.stringify({ ...proposal, paths: [...changes.keys()] }), {
    flag: "wx",
  });
}

module.exports = { plan };
if (require.main === module) rehearse();
