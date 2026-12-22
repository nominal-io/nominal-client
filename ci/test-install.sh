#!/usr/bin/env bash
# Feed the existing installer the staged release via its two curl calls.
set -euo pipefail
export NOMCTL_INSTALL_DIR="$RUNNER_TEMP/nomctl-install"
export ARCHIVE="$PWD/dist/nomctl-v$VERSION-$TARGET.tar.gz"
curl() {
    case "${!#}" in
        */latest) echo "https://example.invalid/nominal-v$VERSION" ;;
        *) # For downloads the URL precedes -o and its destination.
            [[ "${*: -3:1}" == */download/nominal-v"$VERSION"/"${ARCHIVE##*/}" ]] || return 1
            cp "$ARCHIVE" "${!#}" ;;
    esac
}
# The macOS x86_64 target runs on an ARM builder.
uname() {
    if [[ "$1" == -m && "$TARGET" == x86_64-* ]]; then echo x86_64; else command uname "$@"; fi
}
source rust/client/scripts/install.sh
[[ "$("$NOMCTL_INSTALL_DIR/nomctl" --version)" == "nomctl $VERSION" ]]
