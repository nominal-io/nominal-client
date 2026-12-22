// Only the push-to-main job can hand a prepared worktree to this writer.
const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const { readFileSync } = require("node:fs");

const repo = "nominal-io/nominal-client";
const run = (command, args, input) =>
  execFileSync(command, args, { encoding: "utf8", input, maxBuffer: 32 * 1024 * 1024 }).trim();
const git = (...args) => run("git", ["-c", "credential.helper=!gh auth git-credential", ...args]);

function api(path, method = "GET", data) {
  const args = ["api", "repos/" + repo + "/" + path, "--method", method];
  if (data) args.push("--input", "-");
  return JSON.parse(run("gh", args, JSON.stringify(data)));
}

function update({ branch, title, body, labels, paths }, env, request = api) {
  assert.equal(env.GITHUB_REPOSITORY, repo);
  assert.equal(env.GITHUB_EVENT_NAME, "push");
  assert.equal(env.GITHUB_REF, "refs/heads/main");
  assert.equal(branch, "release-please--branches--main");
  assert.equal(git("rev-parse", "HEAD"), env.GITHUB_SHA);
  const ref = "refs/heads/" + branch;
  const previous = git("for-each-ref", "--format=%(objectname)", "refs/remotes/origin/" + branch);
  const [pr] = request("pulls?state=all&base=main&head=nominal-io:" + branch + "&per_page=1");
  const open = pr?.state === "open";
  const managed = pr?.labels.some(({ name }) => labels.includes(name));
  if (pr?.labels.some(({ name }) => name === "autorelease: snooze")) return;
  if (pr?.merged_at && managed) return; // Await completion of the preceding release.
  if (open) {
    assert.equal(pr.head.sha, previous, "Release PR changed during preparation");
  }

  git("add", "--", ...paths, "uv.lock", "Cargo.lock");
  // Compare the complete changes, including lockfiles. Identical notes alone
  // cannot tell us if the existing release branch needs a repair.
  const diff = (...args) => git("diff", "--raw", "--no-abbrev", "--no-renames", ...args);
  const proposed = diff("--cached", "HEAD");
  assert(proposed, "Empty release commit");
  const changed = !previous || proposed !== diff("HEAD..." + previous);
  if (open && !managed) {
    // The PR may have been created but the labels request failed. Only repair an exact match.
    assert(!changed && pr.title === title && pr.body === body, "Expected a managed release PR");
  }
  if (changed) {
    git(
      "-c",
      "user.name=NomBot",
      "-c",
      "user.email=117409387+nominal-bot@users.noreply.github.com",
      "commit",
      "-m",
      title,
    );
  }
  const refs = new Map(
    git("ls-remote", "origin", "refs/heads/main", ref)
      .split("\n")
      .map((line) => line.split("\t").reverse()),
  );
  assert.equal(refs.get("refs/heads/main"), env.GITHUB_SHA, "main advanced during preparation");
  assert.equal(refs.get(ref) ?? "", previous, "Release branch advanced during preparation");
  if (changed) git("push", "--force-with-lease=" + ref + ":" + previous, "origin", "HEAD:" + ref);

  if (!open || !managed) {
    const target = open ? pr : request("pulls", "POST", { head: branch, base: "main", title, body });
    request("issues/" + target.number + "/labels", "POST", { labels });
  } else if (pr.title !== title || pr.body !== body) {
    request("pulls/" + pr.number, "PATCH", { title, body });
  }
}

module.exports = { update };
if (require.main === module) update(JSON.parse(readFileSync(process.env.PROPOSAL_FILE, "utf8")), process.env);
