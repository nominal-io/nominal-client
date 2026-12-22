const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { mkdtempSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { test } = require("node:test");
const { update } = require("./write.cjs");

const proposal = {
  title: "chore: release main",
  body: "Release notes",
  labels: ["autorelease: pending"],
  branch: "release-please--branches--main",
  paths: ["CHANGELOG.md"],
};

function checkout(t) {
  const original = process.cwd();
  const dir = mkdtempSync(join(tmpdir(), "release-test-"));
  t.after(() => {
    process.chdir(original);
    rmSync(dir, { recursive: true, force: true });
  });
  process.chdir(dir);
  const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.name", "Test");
  git("config", "user.email", "test@example.invalid");
  for (const path of ["Cargo.lock", "uv.lock"]) writeFileSync(path, "base");
  git("add", ".");
  git("commit", "-qm", "base");
  git("clone", "--bare", "-q", ".", "remote.git");
  git("remote", "add", "origin", join(dir, "remote.git"));
  const env = {
    GITHUB_REPOSITORY: "nominal-io/nominal-client",
    GITHUB_EVENT_NAME: "push",
    GITHUB_REF: "refs/heads/main",
    GITHUB_SHA: git("rev-parse", "main"),
  };
  const prepare = (version = "1") => {
    git("switch", "-q", "--detach", env.GITHUB_SHA);
    writeFileSync("CHANGELOG.md", proposal.body);
    writeFileSync("uv.lock", version);
    writeFileSync("Cargo.lock", version);
    writeFileSync("unrelated", "keep out");
  };
  prepare();
  return { git, env, prepare };
}

test("one PR receives both locks, skips unchanged runs and repairs lock-only drift", (t) => {
  const { git, env, prepare } = checkout(t);
  const remote = "origin/" + proposal.branch;
  const writes = [];
  let pr;
  function request(path, method, data) {
    if (!method) return pr ? [pr] : [];
    writes.push([path, method, data]);
    return { number: 42 };
  }
  update(proposal, env, request);
  const head = git("rev-parse", remote);
  assert.equal(git("rev-parse", head + "^"), env.GITHUB_SHA);
  assert.equal(git("ls-tree", "--name-only", head), "CHANGELOG.md\nCargo.lock\nuv.lock");
  const { title, body, branch } = proposal;
  assert.deepEqual(writes.splice(0), [
    ["pulls", "POST", { title, body, base: "main", head: branch }],
    ["issues/42/labels", "POST", { labels: proposal.labels }],
  ]);
  pr = { number: 42, title, body, state: "open", labels: [], head: { sha: head } };
  prepare();
  update(proposal, env, request);
  assert.deepEqual(writes.splice(0), [["issues/42/labels", "POST", { labels: proposal.labels }]]);
  pr.labels = [{ name: proposal.labels[0] }];
  update(proposal, env, request);
  assert.equal(git("rev-parse", remote), head);
  assert.equal(git("rev-parse", "HEAD"), env.GITHUB_SHA);
  prepare("2");
  update(proposal, env, request);
  for (const path of ["uv.lock", "Cargo.lock"]) assert.equal(git("show", remote + ":" + path), "2");
  assert.deepEqual(writes, []);
  prepare("2");
  assert.throws(() => update(proposal, env, request), /PR changed/);
  pr.head.sha = git("rev-parse", remote);
  prepare("2");
  update({ ...proposal, body: "Corrected notes" }, env, request);
  assert.deepEqual(writes, [["pulls/42", "PATCH", { title, body: "Corrected notes" }]]);
  assert.equal(git("rev-parse", remote), pr.head.sha);
});

test("refuse a stale main, foreign event or different destination before writing", (t) => {
  const { git, env } = checkout(t);
  const read = (_, method) => {
    assert(!method);
    return [];
  };
  assert.throws(() => update(proposal, { ...env, GITHUB_EVENT_NAME: "pull_request" }, read));
  assert.throws(() => update({ ...proposal, branch: "main" }, env, read));
  git("commit", "--allow-empty", "-qm", "new main");
  git("push", "-q", "origin", "HEAD:main");
  git("switch", "-q", "--detach", env.GITHUB_SHA);
  assert.throws(() => update(proposal, env, read), /main advanced/);
  assert.equal(git("ls-remote", "origin", "refs/heads/" + proposal.branch), "");
});
