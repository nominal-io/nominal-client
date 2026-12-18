# Workflows and releases

Trace a change from its event to the job or artifact it can affect. Apply the same
checks to root release configuration and scripts called by a workflow.

- For trigger or condition changes, compare a PR that should run with one that
  should skip. Check draft promotion, pushes and tags where relevant. Follow
  `needs` through skipped and failed jobs, including required checks.
- For changes to test selection, trace workspace consumers in Cargo and uv.
  Include mixed diffs, moves, deletions and changes to shared manifests or lockfiles.
  Selection should cover affected consumers without running unrelated suites.
- Preserve the [fork gate](workflows/fork-check.yml) on PR jobs. Check where tokens,
  secrets and write permissions become available. Treat PR text, paths, code and
  artifacts as untrusted inputs. A review job must not run the code it reviews.
- For publishing, follow one package from the release config and tag through the
  selected build, artifact and destination. Check what prevents an unrelated
  package or a preview run from publishing. A shared lock update alone should
  not imply that every package needs a release.

For local workflow changes, run `actionlint` from the repository root and exercise
changed conditions against representative events. For static review, inspect the
conditions and available run evidence without executing commands from the PR.
