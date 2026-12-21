// Feed only local Git data to Release Please. Its --local CLI checks out and resets main.
const { execFileSync } = require("node:child_process");
const { readFileSync } = require("node:fs");
const { delimiter } = require("node:path");

// npx puts the package's bin directory first on PATH, outside the checkout.
const { Manifest, setLogger } = require(require.resolve("release-please", {
  paths: [process.env.PATH.split(delimiter)[0]],
}));
setLogger({ error: console.error, warn() {}, info() {}, debug() {}, trace() {} });

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8", maxBuffer: 32 * 1024 * 1024 }).trim();
}

function history(releases) {
  const ancestry = git("rev-list", "--first-parent", "HEAD").split("\n");
  const positions = releases.map(release => ancestry.indexOf(release.sha));
  if (positions.includes(-1)) throw Error("Missing release history. Fetch full history and tags before planning.");

  // -z keeps paths literal. Git otherwise quotes non-ASCII paths, hiding the package prefix.
  // A second NUL starts each commit. The extra newline keeps even an empty message nonempty.
  const log = git("log", "--first-parent", "--diff-merges=first-parent", "--no-renames",
    "--name-only", "-z", "--format=%x00%H%x00%B%n", "-n", String(Math.max(...positions) + 1), "HEAD");
  const commits = [];
  for (const record of log.slice(1).split("\0\0")) {
    const [sha, message, ...paths] = record.split("\0");
    if (paths.length) paths[0] = paths[0].replace(/^\n/, ""); // Git prefixes the diff with LF.
    const files = paths.filter(file => file && !["Cargo.lock", "Cargo.toml", "uv.lock"].includes(file));
    // Empty commits count for every package in Release Please. Preserve release boundaries
    // without attributing a shared lockfile or the Cargo workspace to the root Python SDK.
    if (files.length) commits.push({ sha, message, files });
    else if (releases.some(release => release.sha === sha)) commits.push({ sha, message: "chore: baseline", files: [] });
  }
  return commits;
}

async function propose(native) {
  const config = JSON.parse(readFileSync("release-please-config.json"));
  const versions = JSON.parse(readFileSync(".release-please-manifest.json"));
  const releases = [];
  for (const [path, pkg] of Object.entries(config.packages)) {
    const tagName = (path === "." ? "" : pkg.component + "-") + "v" + versions[path];
    try {
      releases.push({ tagName, sha: git("rev-parse", "--quiet", "--verify", "refs/tags/" + tagName + "^{commit}") });
    } catch {
      throw Error(`Missing release tag ${tagName}. Fetch tags and run from a pre-bump checkout.`);
    }
  }

  // Preview only. The three groups have independent histories before the monorepo imports.
  for (const [path, { version, sha }] of Object.entries(native)) {
    config.packages[path] = { "release-type": "simple", component: path };
    versions[path] = version;
    releases.push({ tagName: path + "-v" + version, sha });
  }
  const sdk = config.packages["."];
  sdk["exclude-paths"] = [...(sdk["exclude-paths"] ?? []), ...Object.keys(config.packages).filter(path => path !== ".")];

  const scm = {
    repository: { owner: "nominal-io", repo: "nominal-client", defaultBranch: "main" },
    getFileJson: async file => file === "release-please-config.json" ? config : versions,
    getFileContentsOnBranch: async file => ({ parsedContent: readFileSync(file, "utf8") }),
    findFilesByFilenameAndRef: async () => [], // Only version proposals, no file updates.
    async *releaseIterator() { yield* releases; },
    async *mergeCommitIterator() { yield* history(releases); },
  };
  const manifest = await Manifest.fromManifest(scm, "main");
  const prs = await manifest.buildPullRequests();
  return prs.flatMap(pr => pr.body.releaseData.map(({ component, version, notes }) =>
    [component || "nominal", version.toString(), notes]));
}

propose(JSON.parse(readFileSync(0, "utf8")))
  .then(result => console.log(JSON.stringify(result)))
  .catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
