const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { mkdtempSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { test } = require("node:test");
const { update } = require("./write.cjs");

test("refresh one release branch only when its contents change and main is current", (t) => {
  const cwd = process.cwd();
  const dir = mkdtempSync(join(tmpdir(), "release-test-"));
  t.after(() => {
    process.chdir(cwd);
    rmSync(dir, { recursive: true, force: true });
  });
  process.chdir(dir);
  const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "main");
  git("config", "user.name", "Test");
  git("config", "user.email", "test@example.invalid");
  git("commit", "--allow-empty", "-qm", "base");
  git("clone", "--bare", "-q", ".", "remote.git");
  git("remote", "add", "origin", join(dir, "remote.git"));
  const env = {
    GITHUB_REPOSITORY: "nominal-io/nominal-client",
    GITHUB_EVENT_NAME: "push",
    GITHUB_REF: "refs/heads/main",
    GITHUB_SHA: git("rev-parse", "main"),
  };
  const branch = "release-please--branches--main";
  const proposal = {
    branch,
    title: "chore: release main",
    body: "Notes",
    labels: ["autorelease: pending"],
    paths: ["CHANGELOG.md"],
  };
  const head = () => git("rev-parse", "origin/" + branch);
  const prepare = (lock) => {
    git("switch", "-q", "--detach", env.GITHUB_SHA);
    writeFileSync("CHANGELOG.md", proposal.body);
    writeFileSync("uv.lock", lock);
    writeFileSync("Cargo.lock", lock);
    writeFileSync("unrelated", "keep out");
  };

  prepare("1");
  const writes = [];
  update(proposal, env, (path, method) => {
    if (!method) return [];
    writes.push(path);
    return { number: 42 };
  });
  assert.deepEqual(writes, ["pulls", "issues/42/labels"]);
  assert.equal(git("ls-tree", "--name-only", head()), "CHANGELOG.md\nCargo.lock\nuv.lock");

  const original = head();
  const existing = (_, method) => {
    assert(!method, "Unchanged release notes need no API writes");
    return [{ ...proposal, state: "open", head: { sha: head() }, labels: [{ name: proposal.labels[0] }] }];
  };
  prepare("1");
  assert.throws(() => update({ ...proposal, branch: "main" }, env, existing), /main/);
  assert.throws(() => update(proposal, { ...env, GITHUB_EVENT_NAME: "pull_request" }, existing), /push/);
  update(proposal, env, existing);
  assert.equal(git("rev-parse", "HEAD"), env.GITHUB_SHA);
  assert.equal(head(), original);

  prepare("2");
  update(proposal, env, existing);
  for (const file of ["uv.lock", "Cargo.lock"]) assert.equal(git("show", head() + ":" + file), "2");

  git("push", "-q", "origin", "HEAD:main");
  const updated = head();
  prepare("3");
  assert.throws(() => update(proposal, env, existing), /main advanced/);
  assert.equal(head(), updated);
});
