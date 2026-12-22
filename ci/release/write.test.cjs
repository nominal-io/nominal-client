const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { mkdtempSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { test } = require("node:test");
const { update } = require("./write.cjs");

const branch = "release-please--branches--main";
const proposal = {
  branch,
  title: "chore: release main",
  body: "Notes",
  labels: ["autorelease: pending"],
  paths: ["CHANGELOG.md"],
};

function createRelease(t) {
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
  const pr = { ...proposal, state: "open", head: { sha: head() }, labels: [{ name: proposal.labels[0] }] };
  return { git, env, prepare, head, writes, pr };
}

function readOnly(pr) {
  return (_, method) => {
    assert(!method, "Unexpected API write");
    return [pr];
  };
}

test("refresh one release branch only when its contents change", (t) => {
  const { git, env, prepare, head, writes, pr } = createRelease(t);
  assert.deepEqual(writes, ["pulls", "issues/42/labels"]);
  assert.equal(git("ls-tree", "--name-only", head()), "CHANGELOG.md\nCargo.lock\nuv.lock");

  const existing = readOnly(pr);
  prepare("1");
  assert.throws(() => update({ ...proposal, branch: "main" }, env, existing), /main/);
  assert.throws(() => update(proposal, { ...env, GITHUB_EVENT_NAME: "pull_request" }, existing), /push/);
  update(proposal, env, existing);
  assert.equal(git("rev-parse", "HEAD"), env.GITHUB_SHA);
  assert.equal(head(), pr.head.sha);

  prepare("2");
  update(proposal, env, existing);
  for (const file of ["uv.lock", "Cargo.lock"]) assert.equal(git("show", head() + ":" + file), "2");
});

test("leave snoozed and merged-but-pending releases untouched even when locks change", (t) => {
  const { env, prepare, head, pr } = createRelease(t);
  prepare("2");
  update(proposal, env, readOnly({ ...pr, labels: [...pr.labels, { name: "autorelease: snooze" }] }));
  assert.equal(head(), pr.head.sha);
  update(proposal, env, readOnly({ ...pr, state: "closed", merged_at: "2026-01-01T00:00:00Z" }));
  assert.equal(head(), pr.head.sha);
});

test("never claim an unlabelled PR with different notes even if its files match", (t) => {
  const { env, prepare, head, pr } = createRelease(t);
  prepare("1");
  for (const edit of [{ title: "Manual release" }, { body: "Edited notes" }]) {
    const unmanaged = readOnly({ ...pr, ...edit, labels: [] });
    assert.throws(() => update(proposal, env, unmanaged), /Expected a managed release PR/);
  }
  assert.equal(head(), pr.head.sha);
});

test("refuse a stale checkout when main advances", (t) => {
  const { git, env, prepare, head, pr } = createRelease(t);
  git("push", "-q", "origin", "HEAD:main");
  prepare("2");
  assert.throws(() => update(proposal, env, readOnly(pr)), /main advanced/);
  assert.equal(head(), pr.head.sha);
});

test("refuse a remote release branch change after checkout", (t) => {
  const { git, env, prepare, pr } = createRelease(t);
  prepare("2");
  // Move only the bare remote, leaving the runner's tracking ref and PR snapshot stale.
  const ref = "refs/heads/" + branch;
  git("--git-dir=remote.git", "update-ref", ref, env.GITHUB_SHA, pr.head.sha);
  assert.throws(() => update(proposal, env, readOnly(pr)), /Release branch advanced/);
  assert.equal(git("--git-dir=remote.git", "rev-parse", ref), env.GITHUB_SHA);
});
