#!/usr/bin/env bash
# A GitHub release can appear before the next crate in its group is indexed.
set -euo pipefail
crate=$1
version=$2
for attempt in {1..6}; do
  if curl --fail --silent --show-error "https://index.crates.io/no/mi/$crate" |
      jq -se --arg v "$version" 'any(.[]; .vers == $v and .yanked == false)' > /dev/null; then
    exit 0
  fi
  if [[ "$attempt" != 6 ]]; then sleep 10; fi
done
echo "Missing or yanked crate: $crate $version" >&2
exit 1
