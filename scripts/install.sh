#!/bin/sh
# Installs the newest release of Yonder as ~/.local/bin/yonder, or updates it:
#
#   curl -fsSL https://github.com/calebj0seph/yonder/releases/latest/download/install.sh | sh
set -eu

# Called in the last line, so that nothing runs if only a part of this script arrives.
main() {
  # Keeps other users from changing the new directories, even if the shell's `umask` would allow it.
  umask go-w

  downloads=https://github.com/calebj0seph/yonder/releases/latest/download
  directory=$HOME/.local/bin

  case "$(uname -s) $(uname -m)" in
    "Linux x86_64") archive=yonder-linux-x86_64 ;;
    "Linux aarch64" | "Linux arm64") archive=yonder-linux-aarch64 ;;
    "Darwin x86_64") archive=yonder-macos-x86_64 ;;
    "Darwin arm64") archive=yonder-macos-aarch64 ;;
    *) fail "Yonder has no release for $(uname -s) on $(uname -m)." ;;
  esac

  # On the same file system as the program, so that `mv` replaces the program in one step, even while it runs.
  mkdir -p "$directory"
  temporary=$(mktemp -d "$directory/.yonder-install.XXXXXX")
  trap 'rm -rf "$temporary"' EXIT
  # Some shells, such as dash, skip the EXIT trap when a signal ends them.
  trap 'exit 1' HUP INT TERM

  echo "Downloading $archive.tar.gz"
  curl -fsSL --proto-redir =https -o "$temporary/$archive.tar.gz" "$downloads/$archive.tar.gz"
  curl -fsSL --proto-redir =https -o "$temporary/SHA256SUMS" "$downloads/SHA256SUMS"

  if command -v sha256sum > /dev/null; then
    checksum=$(sha256sum < "$temporary/$archive.tar.gz")
  else
    checksum=$(shasum -a 256 < "$temporary/$archive.tar.gz")
  fi
  if ! grep -qxF "${checksum%% *}  $archive.tar.gz" "$temporary/SHA256SUMS"; then
    fail "The checksum of $archive.tar.gz is wrong, so nothing was installed. Run the command again."
  fi

  # Without `-o`, `root` would give the program to the user ID in the archive.
  tar -xzof "$temporary/$archive.tar.gz" -C "$temporary"
  # Also shows that the program runs on this system, before it replaces the old one.
  version=$("$temporary/$archive/yonder" --version)
  mv -f "$temporary/$archive/yonder" "$directory/yonder"
  echo "Installed $version as $directory/yonder"

  case ":$PATH:" in
    *":$directory:"*) ;;
    *) explain_path ;;
  esac
}

fail() {
  echo "$1" >&2
  exit 1
}

explain_path() {
  profile=.profile
  if [ -f "$HOME/.bash_profile" ]; then profile=.bash_profile; fi
  case ${SHELL-} in */zsh) profile=.zprofile ;; esac

  echo
  echo "A server needs nothing else. On the client, the computer where you edit, add this line to ~/$profile"
  echo "and log in again, so that your shell finds \`yonder\`:"
  echo
  echo "  export PATH=\"\$HOME/.local/bin:\$PATH\""
}

main
