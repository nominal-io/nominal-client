#!/usr/bin/env bash
# Resolve the group from the checked-out manifests, including on a branch dry run.
set -euo pipefail
case "$1" in
  nominal) owner=nominal; peer=nominal-cli ;;
  streaming) owner=nominal-streaming; peer=py-nominal-streaming ;;
  *) exit 1 ;;
esac
if [[ -n "${RELEASE_TAG:-}" && "$(git rev-parse HEAD)" != "$GITHUB_SHA" ]]; then
  echo "The release tag moved since this workflow was triggered" >&2
  exit 1
fi
metadata=$(cargo metadata --locked --no-deps --format-version 1)
version=$(jq -er --arg owner "$owner" '.packages[] | select(.name == $owner).version' <<<"$metadata")
peer_version=$(jq -er --arg peer "$peer" '.packages[] | select(.name == $peer).version' <<<"$metadata")
tag="$1-v$version"
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ || "$version" != "$peer_version" || "${RELEASE_TAG:-$tag}" != "$tag" ]]; then
  echo "Release tag ${RELEASE_TAG:-<preview>} disagrees with $owner=$version, $peer=$peer_version" >&2
  exit 1
fi
echo "tag=$tag" >> "$GITHUB_OUTPUT"
echo "version=$version" >> "$GITHUB_OUTPUT"
