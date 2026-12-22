// The pinned Release Please strategy owns conventional commits, semver and
// changelogs. All Git and package selection happens before this adapter.
const { readFileSync } = require("node:fs");
const { delimiter } = require("node:path");
const { createRequire } = require("node:module");

// npx prepends its package bin directory to PATH.
const load = createRequire(require.resolve("release-please", {
  paths: [process.env.PATH.split(delimiter)[0]],
}));
const { setLogger } = load("./index");
const { parseConventionalCommits } = load("./commit");
const { buildStrategy } = load("./factory");
const { TagName } = load("./util/tag-name");
setLogger({ error: console.error, warn() {}, info() {}, debug() {}, trace() {} });

async function propose(groups) {
  const config = JSON.parse(readFileSync("release-please-config.json"));
  const proposals = {};
  for (const { name, component, tag, sha, commits } of groups) {
    if (!commits.length) continue;
    const strategy = await buildStrategy({
      github: { repository: { owner: "nominal-io", repo: "nominal-client", defaultBranch: "main" } },
      releaseType: "simple", component,
      changelogSections: config["changelog-sections"],
    });
    const pr = await strategy.buildReleasePullRequest(parseConventionalCommits(commits), { tag: TagName.parse(tag), sha });
    if (pr) {
      const [{ version, notes }] = pr.body.releaseData;
      proposals[name] = { version: version.toString(), notes };
    }
  }
  return proposals;
}

propose(JSON.parse(readFileSync(0, "utf8")))
  .then(result => console.log(JSON.stringify(result)))
  .catch(error => {
    console.error(error.stack);
    process.exitCode = 1;
  });
