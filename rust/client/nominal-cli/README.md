# nomctl

`nomctl` is the command-line interface for Nominal.

## Install

Install the latest release for your system on macOS/Linux:

```sh
curl -fsSL https://raw.githubusercontent.com/nominal-io/nominal-client-rs/main/scripts/install.sh | sh
```

Windows (PowerShell):

```powershell
irm https://raw.githubusercontent.com/nominal-io/nominal-client-rs/main/scripts/install.ps1 | iex
```

On macOS/Linux, add `~/.local/bin` to your `PATH`. Windows updates your user `PATH` automatically.
Rerun the installer to update. To build from source, use Rust 1.91 or later and run `cargo install nominal-cli --locked`.

## First-time setup

Create an API key, as in [API Keys Setup](https://dev.nominal.io/quickstart/api-keys-setup/), then run the interactive setup:

```sh
nomctl config init
```

The wizard stores a named profile in `~/.config/nominal/config.yml`, including your API URL, API key, and workspace.

You can also create or update a profile non-interactively:

```sh
nomctl config profile add production \
  --url https://api.nominal.io/api \
  --workspace-rid '<ri.security.instance.workspace.identifier>' \
  --token '<api key>'  # DO NOT COMMIT THIS
```

Select a profile with `--profile` or `NOMINAL_PROFILE`:

```sh
nomctl --profile production user who-am-i
NOMINAL_PROFILE=production nomctl fs drive list
```

## Common commands

```sh
# Discover commands and their arguments
nomctl --help
nomctl fs --help

# Manage profiles
nomctl config profile list
nomctl config profile show production

# List drives and their contents
nomctl fs drive list
nomctl fs ls my-drive:/
nomctl fs tui                 # interactive Drive browser
nomctl fs tui my-drive        # open a specific Drive

# Generate shell completions
nomctl completions zsh
```

The Drive TUI begins with a table of drives and opens folders in Finder-style
columns, with details for the current selection in a right-hand panel. The
active drive and path are shown in the outer frame. Use the
arrow keys (or `h`/`j`/`k`/`l`) to navigate; Right or Enter opens the selected
folder, and Left or Esc returns to the prior folder or drive table. Click rows
to select them, or double-click to open a drive or folder. Upload, download,
and removal
use in-TUI dialogs (`u`, `d`, and `x`). To move a file, press `m`, optionally
browse to a destination folder, then press `m` again to edit or confirm the
full destination path (including a new folder). Press `r` to refresh or `q` to
quit.

Use `nomctl help-all` to print detailed help for every command.
