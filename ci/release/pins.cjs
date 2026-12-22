// Release Please parses commits and owns version selection, changelogs and the merged proposal.
const assert = require("node:assert/strict");
const { delimiter } = require("node:path");

// npx puts the pinned package's bin directory first on PATH. Use only its public exports.
const [bin] = process.env.PATH.split(delimiter);
const api = require(require.resolve("release-please", { paths: [bin] }));
const { Manifest, registerPlugin, setLogger } = api;
exports.api = api;
setLogger({ debug() {}, info() {}, trace() {}, warn() {}, error: console.error });

const consumers = { streaming: [".", "rust/client"], video: ["."] };

function pin(path, name, previous, version) {
  // Change only the version in the existing requirement. Keep extras, markers and features intact.
  const cargo = path === "Cargo.toml";
  const pattern = cargo
    ? new RegExp("^(" + name + ' = \\{ path = "[^"]+", version = ")=?([\\d.]+)(?=")', "gm")
    : new RegExp('^(\\s*"' + name + '==)([\\d.]+)(?=;|")', "gm");
  return {
    path,
    createIfMissing: false,
    updater: {
      updateContent(text) {
        const matches = [...text.matchAll(pattern)];
        assert.equal(matches.length, 1, "Expected one exact requirement for " + name);
        assert.equal(matches[0][2], String(previous), "Stale requirement for " + name);
        return text.replace(pattern, (_, prefix) => prefix + (cargo ? "=" : "") + version);
      },
    },
  };
}

registerPlugin("sdk-pins", ({ type: { adopt, baseline } }) => ({
  async preconfigure(strategies, commits, releases) {
    // A release PR can advance the manifest before its tags exist. Never replay
    // the full history as if those packages had never been released.
    for (const path of Object.keys(strategies)) {
      if (!releases[path]?.sha) {
        const name = path === "." ? "the Python SDK" : path;
        console.warn(`Waiting for a release tag for ${name}. Check the manifest and fetch tags.`);
        for (const key of Object.keys(commits)) commits[key] = [];
        return strategies;
      }
    }
    // The Python project at "." otherwise inherits unrelated root files such as Cargo.lock.
    // Drop nominal/ after the pending Python release spanning the directory move ships.
    commits["."] = commits["."].filter((commit) =>
      commit.files.some(
        (path) =>
          ["pyproject.toml", "README.md", "LICENSE", "NOTICE"].includes(path) ||
          path.startsWith("nominal/") ||
          path.startsWith("python/nominal/"),
      ),
    );
    for (const [provider, version] of Object.entries(adopt ?? {})) {
      for (const sdk of consumers[provider]) {
        commits[sdk].push({ sha: "", message: "deps: nominal-" + provider + " " + version });
      }
    }
    return strategies;
  },

  processCommits(commits) {
    return commits;
  },

  async run(candidates) {
    if (!adopt) return candidates;
    const prs = new Map(candidates.map(({ path, pullRequest }) => [path, pullRequest]));
    for (const [provider, version] of Object.entries(adopt)) {
      assert.equal(String(prs.get(provider)?.version), version, "Native proposal changed");
      for (const sdk of consumers[provider]) {
        assert(prs.has(sdk), "Missing SDK adoption in " + sdk);
        const path = sdk === "." ? "pyproject.toml" : "Cargo.toml";
        prs.get(sdk).updates.push(pin(path, "nominal-" + provider, baseline[provider], version));
      }
    }
    const rust = prs.get("rust/client");
    if (rust) rust.updates.push(pin("Cargo.toml", "nominal", baseline["rust/client"], rust.version));
    return candidates;
  },
}));

// Preview first so even a pending feature or breaking change is versioned by Release
// Please. Both passes read the same local snapshot. Neither has a GitHub writer.
exports.propose = async (source) => {
  const manifest = (options) =>
    Manifest.fromManifest(source, "main", undefined, undefined, {
      plugins: [{ type: "sdk-pins", ...options }],
    });
  const first = await manifest();
  const proposals = await first.buildPullRequests();
  assert(proposals.length <= 1, "Expected one rolling release PR");
  if (!proposals.length) return;
  const adopt = Object.fromEntries(
    proposals[0].body.releaseData
      .filter(({ component }) => Object.hasOwn(consumers, component))
      .map(({ component, version }) => [component, String(version)]),
  );
  const batch = await manifest({ adopt, baseline: first.releasedVersions });
  const [proposal] = await batch.buildPullRequests();
  return proposal;
};
