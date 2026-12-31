<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg">
  <img src="docs/logo.svg" alt="The logo of Yonder, a Y whose right arm is an arrow" width="96" height="96">
</picture>

# Yonder

Yonder copies a directory from your machine to remote servers over SSH, keeps the copies up to date while you edit, and runs commands in them. You edit on your own machine, and build, test or run on another one. It's made for developers and coding agents.

- **Fast.** Yonder watches the directory, and a saved change usually reaches the server within a second. When a large file changes, only the changed parts are sent. Large transfers use several SSH connections if that makes them faster.
- **Commands run on your latest files.** Before Yonder runs a command on a server, it waits until all your changes have arrived there.
- **Works with your SSH setup.** Yonder uses your own `ssh`, with its configuration, keys and agent. It opens no ports of its own and needs no administrator rights.
- **Several servers.** One directory can go to more than one server at once.
- **No half-written files.** A file on the server is replaced only when the new version has arrived completely.
- **Sandboxed.** The process that writes your files on the server runs in a sandbox that limits it to your copies.
- **Supports Linux, macOS and Windows** on your machine, and Linux and macOS on the server.

## Requirements

| | Your machine | The server |
| --- | --- | --- |
| **System** | Linux, macOS or Windows | Linux on x86-64 or ARM64 with kernel 6.2 or later (`uname -r`) \*, or macOS |
| **SSH** | `ssh` configured to connect without a password prompt | An SSH server |
| **To build Yonder** | Rust 1.101 or later (for example from [rustup](https://rustup.rs)) and a C compiler (`sudo apt install build-essential` on Ubuntu and Debian) | The same, or nothing if you [copy a finished build](docs/guide.md#set-up-a-server) |

\* Kernels from 5.8 work too, but some of them need [an extra step](docs/guide.md#protect-the-server) and then run without the sandbox.

Yonder is tested on macOS 26. It is built for macOS 11 and later, but older versions than 26 aren't tested.

## Install

There are no prebuilt binaries, so build Yonder from source. On your machine, run:

```sh
git clone https://github.com/calebj0seph/yonder.git
cd yonder
cargo install --path . --locked
```

This puts `yonder` into `~/.cargo/bin`. The server needs `yonder` too, built from the same commit. Run the same commands there, or [copy a finished build](docs/guide.md#set-up-a-server).

If you work with a coding agent, also install [the skill](skills/yonder/SKILL.md) that teaches it to use Yonder. Copy the directory `skills/yonder` to where your agent looks for skills.

## What happens to your files

Yonder copies everything in the directory, including `.git` and hidden files. If you want to leave something out, list it in a file called `.yonderignore` in that directory, [as the guide shows](docs/guide.md#choose-what-is-copied). Keep secrets that must never leave your machine out of the directory altogether.

From then on, the copy on a server follows your directory. When you change or delete a file on your machine, the same happens on the server. When a copied file is changed on the server, your version replaces it the next time you run a command there. Files that exist only on the server, such as build output, stay.

There is one exception. If you delete the whole directory while Yonder is watching it, its copies are deleted with everything in them. So don't use a copy as a backup.

## Quick start

Run these commands on your machine. First, add a server. You choose its name, here `devbox`, and tell Yonder how to reach it and where `yonder` is installed on it:

```sh
yonder server add devbox user@devbox.example.com --remote-command "~/.cargo/bin/yonder"
```

Then create a sync for a directory, here `my-project`. If you want to leave files out, write the `.yonderignore` file first. The sync gets the name of the directory, and the copy is in `~/yonder/my-project` on the server. If the server already has something else with that name, Yonder leaves it alone and tells you.

```sh
yonder sync create ./my-project --server devbox
```

You can now edit your files as usual, and Yonder copies the changes in the background. To run a command in the copy on the server, use `yonder exec`:

```sh
yonder exec my-project --server devbox "make test"
```

To see how your syncs are doing, run:

```sh
yonder sync list
```

`yonder sync stop my-project` stops the copying, and `yonder sync start my-project` starts it again. After you restart your machine, Yonder's background process isn't running until a command such as `yonder sync list` starts it. [The guide](docs/guide.md#resume-after-a-restart) shows how to do that automatically.

## More

- [The guide](docs/guide.md) covers daily use, setting up a server, scripts and limits.
- `yonder --help` and `yonder <command> --help` explain the options, exit codes and error codes.
- [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and change Yonder. Contributions are welcome.
- [SECURITY.md](SECURITY.md) explains how to report a security problem.

## Licence

Yonder is licensed under the GNU Affero General Public License, version 3 or later. See [LICENSE](LICENSE).
