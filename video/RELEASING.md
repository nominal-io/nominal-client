# Video release plan

The existing PyPI publisher remains active. The monorepo only rehearses
builds. Do not tag a release while the SDK's PyPI workflow still accepts
`v*.*.*` or `*-v*.*.*`. Both patterns match `video-v0.2.4`.

## Before enabling publication

- Keep one version in [Cargo.toml](Cargo.toml). Maturin reads it for the
  `nominal-video` distribution. Use the same stable version for the
  `nominal_video` crate and a dedicated `video-vX.Y.Z` tag. Pick a version
  newer than both registries. Never reuse the existing PyPI 0.2.3 release.
- Confirm crates.io ownership before enabling automation. Check both
  `nominal_video` and `nominal-video`. A missing package does not reserve
  the name. Arrange an authorized first upload and verify team ownership
  before enabling subsequent releases.
- Verify the SDK and streaming workflows ignore video tags. Exercise the
  entire build without write permissions. Review camera coverage and any
  outstanding stream lifecycle regressions separately.
- At cutover, pause and drain the old publisher, recheck both registries,
  and transfer PyPI trust to the reviewed workflow and environment. Enable
  video independently. Keep a single active publisher for each registry.

## One candidate per commit

1. Resolve the approved main SHA once. Require the tag to point to that
   commit on main and to match the manifest version. Use the same SHA for
   every job, including retries. Reject branch builds and untrusted PR
   artifacts in the publishing path.
2. Run the Rust tests and `just video::package-crate` with the workspace
   lock. Stage the verified `.crate`. Build and test the four
   [platform wheels](CONTRIBUTING.md#building-wheels) with the
   installed SDK. Verify package names, versions, license files and the
   exact set of CPython 3.11 stable ABI tags. Require WHIP and RTSP on
   Ubuntu 24.04. Record physical camera acceptance separately.
3. Record the commit, version, filenames, sizes and SHA-256 digests of
   those five files in a manifest. Bind it to the trusted run and immutable
   artifact IDs. Verify the manifest and bytes again after download.
   Reject extra or missing files. A dry run stops here.
4. Serialize production attempts for the version. Check both registries
   before writing. Use an uploader that sends the verified crate bytes.
   A fresh Cargo packaging pass can produce a different archive. Confirm
   the index checksum, then upload the staged wheels to PyPI with
   attestations. Verify the published filenames, digests and publisher.
5. Only after both registries match, attach the four wheels, crate and
   manifest to the GitHub release. Test fresh installs from both registries
   and propose the SDK extra and lockfile update in a separate PR.

## Recovery

Pause on a partial upload or ambiguous response. Reconcile each remote file
against the trusted manifest. Wait for registry propagation before retrying.
Skip only exact matches and retry only missing files from the same run.
Stop on a different digest, publisher, tag target or unexpected file. If the
verified artifacts are lost or a version is unusable, keep SDK adoption
blocked and coordinate a new version. Never move an existing tag or switch
the old publisher back on while the new one can write.
