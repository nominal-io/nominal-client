#!/bin/sh
# Install the latest nomctl release. Keep this script compatible with POSIX sh.
set -eu

main() {
    for command in curl jq tar uname mktemp install; do
        command -v "$command" >/dev/null 2>&1 || {
            echo "Required command not found: $command" >&2
            exit 1
        }
    done

    case "$(uname -s)" in
        Darwin) platform=apple-darwin ;;
        Linux) platform=unknown-linux-gnu ;;
        *) echo 'Unsupported OS. Use install.ps1 on Windows.' >&2; exit 1 ;;
    esac
    case "$(uname -m)" in
        x86_64|amd64) arch=x86_64 ;;
        arm64|aarch64) arch=aarch64 ;;
        *) echo 'Unsupported CPU architecture; expected x86_64 or ARM64.' >&2; exit 1 ;;
    esac

    # The release list mixes Python, streaming and Rust SDK releases. On the
    # first cutover the last available archive may still live in the old repo.
    tag=
    for repo in nominal-client nominal-client-rs; do
        page=1
        while :; do
            releases=$(curl --proto '=https' --tlsv1.2 -fsSL \
                "https://api.github.com/repos/nominal-io/$repo/releases?per_page=100&page=$page")
            tag=$(printf '%s' "$releases" | jq -r --arg target "$arch-$platform.tar.gz" '
                first(.[] | select(.draft == false and .prerelease == false)
                    | select(.tag_name | test("^nominal-v[0-9]+\\.[0-9]+\\.[0-9]+$"))
                    | .tag_name as $tag
                    | select(any(.assets[]; .name == ("nomctl-" + ($tag | ltrimstr("nominal-")) + "-" + $target)))
                    | $tag) // empty')
            [ -z "$tag" ] || break 2
            [ "$(printf '%s' "$releases" | jq length)" -eq 100 ] || break
            page=$((page + 1))
        done
    done
    [ -n "$tag" ] || { echo "No nomctl archive for $arch-$platform" >&2; exit 1; }
    base="https://github.com/nominal-io/$repo/releases"
    name="nomctl-${tag#nominal-}-$arch-$platform"
    destination=${NOMCTL_INSTALL_DIR:-"$HOME/.local/bin"}
    temporary=$(mktemp -d)
    trap 'rm -rf "$temporary"' EXIT
    trap 'exit 1' HUP INT TERM

    echo "Installing $name to $destination"
    curl --proto '=https' --tlsv1.2 -fsSL "$base/download/$tag/$name.tar.gz" -o "$temporary/nomctl.tar.gz" || {
        echo 'Could not download the release artifact. It may still be building; try again shortly.' >&2
        exit 1
    }
    tar -xzf "$temporary/nomctl.tar.gz" -C "$temporary" "$name/nomctl"
    mkdir -p "$destination"
    install -m 755 "$temporary/$name/nomctl" "$destination/nomctl"
    echo "Installed nomctl to $destination/nomctl"
    case ":${PATH:-}:" in
        *:"$destination":*) ;;
        *) printf 'Add this directory to PATH in your shell configuration: %s\n' "$destination" ;;
    esac
}

# Execute only after the entire script has been downloaded by a piped shell.
main "$@"
