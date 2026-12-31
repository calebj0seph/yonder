# Using Yonder

Yonder copies a directory on your machine to one or more servers over SSH, keeps the copies up to date while you edit, and runs commands in them. This guide explains how to use Yonder, and the [README](../README.md) shows how to install it and create a first sync.

## How Yonder works

A sync is a directory on your machine together with its copy on one or more servers. You edit the directory, and Yonder brings the changes to the copies, never the other way.

The copying is done by the daemon, a background process on your machine that starts with the first `yonder` command that needs it. While the daemon watches a directory, it copies your changes automatically, usually within a second of saving.

Bringing a server up to date is called a flush. The daemon flushes automatically while it watches the directory. `yonder flush` does it when you ask, and waits until everything has arrived. `yonder exec` also flushes first, and then runs a command in the copy on a server.

The examples on this page use a server called `devbox` and a sync called `my-project`.

## What Yonder changes on the server

A copy mirrors the synced directory. Your machine always wins, so Yonder undoes changes to copied files on a server. Files created on a server stay. When you delete the synced directory on your machine while the sync is watched, Yonder deletes its copies on the servers too, without asking and with everything in them. A mirror doesn't replace a backup, so keep one elsewhere.

| File on the server | What Yonder does |
| --- | --- |
| A copied file that you edit or delete on your machine | Updates or deletes the file on the server |
| A copied file modified on the server | Restores the version from your machine during a flush, at the latest when you next run `yonder flush` or `yonder exec` |
| A file that exists only on the server (such as build output) | Leaves the file alone until the whole copy is deleted, even if you delete a directory containing it on your machine |
| A path created on both your machine and the server | It depends on which one reached the server first. If Yonder had copied yours, it restores your version at each flush. If the server had a file of its own there with different content, the flush fails with `path-blocked` and leaves the server's file alone (rename the local file, or move the server's file out of the way). If both files have the same content, Yonder treats the server's file as a copied file |

Only sync a directory whose parent directory belongs to you, because anyone who can delete a watched directory on your machine can delete its copies on the servers too.

## Choose what is copied

By default, Yonder copies everything in the synced directory on your machine, including `.git` and hidden files. To exclude files, add a `.yonderignore` file at the top of that directory. It uses the same pattern format as `.gitignore`, though Yonder doesn't read `.gitignore` itself, because you may want files on the server that you never commit:

```gitignore
.git
output/
*.log
```

Write `.yonderignore` before you create the sync. Adding a pattern later doesn't delete files that Yonder has already copied, so you have to remove them from the copy yourself, for example with `yonder exec my-project --server devbox "rm -r output"`.

Also list everything there that is built or installed on the server. Otherwise, files at the same path on your machine get in their way, as the last row of [the table above](#what-yonder-changes-on-the-server) describes.

Patterns in `.yonderignore` are case-sensitive, unlike git's default on Windows and macOS, so the pattern `.env` doesn't exclude a file named `.ENV`.

If `.yonderignore` disappears from a sync that had one, Yonder stops copying until you put it back. To drop `.yonderignore` permanently and continue syncing without it, run `yonder flush my-project --without-ignore-file`. That flushes the sync and also copies everything `.yonderignore` used to exclude. If you name only one server with `--server`, the sync's other servers get those files on their next flush.

Keep secrets that must never leave your machine out of the synced directory. Listing them in `.yonderignore` doesn't protect them, because any program that can write to the directory can edit `.yonderignore`.

Some special files and paths, such as sockets, devices and (on Windows) junctions, can't be copied. [Limits](#limits) lists all of them.

## Run commands on the server

`yonder exec` flushes your local changes to the server and then runs a command in the sync's copy on that server, using your login shell. To run `make test` in the copy of the sync `my-project` on `devbox`:

```sh
yonder exec my-project --server devbox "make test"
```

Because each `yonder exec` flushes first, a command always starts from your machine's version of each copied file, undoing any edits that an earlier command made to copied files on the server. When one step modifies a copied file that a later step depends on, combine them into a single `yonder exec` call. Here `update-version.sh` edits a copied file before `make test` runs:

```sh
yonder exec my-project --server devbox "./update-version.sh && make test"
```

For a longer script, pass it on standard input:

```sh
yonder exec my-project --server devbox < steps.sh
```

In PowerShell, pipe the file in instead: `Get-Content -Raw steps.sh | yonder exec my-project --server devbox`.

## Pause or stop the copying

A sync is in one of three states, and stays in it when you restart your machine:

| State | What copies | How to set it |
| --- | --- | --- |
| Watched (default) | Yonder watches the directory and copies changes automatically, and `yonder flush` and `yonder exec` work as usual | `yonder sync start my-project` |
| `--no-watch` | Only `yonder flush` and `yonder exec` copy changes | `yonder sync start my-project --no-watch` |
| Stopped | Nothing copies, and `yonder flush` and `yonder exec` refuse to run | `yonder sync stop my-project` |

If you want to edit locally while a long command runs on the server, pause automatic copying, because a command can fail when its files change while it runs:

```sh
yonder sync start my-project --no-watch
```

You can run this whether the sync `my-project` is already running or stopped. To turn automatic copying back on, run `yonder sync start my-project`.

`yonder sync list` shows whether automatic copying is active in its `WATCHED` column: `yes` when Yonder is watching the directory, `starting` just before that, `no` when the sync is stopped or uses `--no-watch`, and `failed` when watching doesn't work. A sync that is stopped also has the state `stopped`.

## Work in the copy yourself

To work in the copy of a sync from a terminal on the server, run `yonder flush` on your machine first so the server has all your changes, then run `yonder path` to see where the copy is on that server:

```sh
yonder flush my-project
yonder path my-project --server devbox
```

Make your edits on your machine rather than in the copy on the server, because the next flush replaces any copied file you change on the server.

## Delete, move or rename a synced directory

Deleting a watched directory deletes its copies. Renaming it, moving it on the same drive or moving it to the recycle bin doesn't:

| What you do on your machine | What happens on the servers |
| --- | --- |
| Delete the directory while the sync is watched | Yonder deletes the sync and its copies, including all files created in them |
| Move the directory to another drive while the sync is watched | Same as deleting while watched, because moving across drives copies the directory and then deletes the original |
| Delete the directory while the sync is stopped, running with `--no-watch`, or while the daemon isn't running | The copies stay, even after you start the sync or the daemon again. `yonder sync list` shows `local-root-missing` |
| Rename the directory, move it on the same drive, or move it to the recycle bin | The copies stay. Yonder stops copying, and after a rename or move you need to give Yonder the new path before it copies again |
| Run `yonder sync stop my-project` | The copies stay, and Yonder copies nothing until you run `yonder sync start my-project` |
| Run `yonder sync delete my-project --yes` | Yonder deletes the sync and its copies on the servers. The directory on your machine stays |

To see what `yonder sync delete` would remove before deleting anything, run `yonder sync delete my-project` without `--yes`. It lists the directories on the servers that it would delete, deletes nothing, and exits with an error.

If you deleted the directory and the copies stayed, fetch anything you still need from them, for example with `scp`, and then remove the sync and its copies with `yonder sync delete my-project --yes`.

After you rename a synced directory or move it on the same drive, run `yonder sync create` again with the new path, the same sync name and the same servers, and with `--no-watch` if the sync ran without watching:

```sh
yonder sync create ./new-name --name my-project --server devbox
```

## Resume after a restart

After you restart your machine, Yonder's background process (the daemon) isn't running, so Yonder copies nothing until you run a command such as `yonder sync list`. To start the daemon automatically instead, run `yonder sync list` from a startup file. If your SSH key has a passphrase, it needs to be loaded in your SSH agent before that command runs.

On Linux and macOS, add this line to `~/.profile`, to `~/.bash_profile` if that exists, or to `~/.zprofile` for zsh. On macOS, those files run when you open your first terminal window:

```sh
(yonder sync list >/dev/null 2>&1 &)
```

On Windows, run this once in PowerShell to create a file that Windows runs whenever you sign in:

```powershell
Set-Content "$([Environment]::GetFolderPath('Startup'))\yonder.cmd" '@yonder sync list >nul 2>&1'
```

## Copy to several servers

A sync can have more than one server. Install `yonder` on the new server [as on the first one](#set-up-a-server) and add it. Then run `yonder sync create` with all the servers that the sync should have. If the sync exists already, that means its present servers and the new one, and `--name` if its name isn't that of the directory:

```sh
yonder server add buildbox user@buildbox.example.com --remote-command "~/.cargo/bin/yonder"
yonder sync create ./my-project --server devbox --server buildbox
```

If you leave out a server that the sync already uses, `yonder sync create` refuses with `sync-exists`, so a server isn't removed by accident.

To remove a server from a sync, delete its copy with `yonder sync delete`. Running the command without `--yes` lists what it would delete without changing anything:

```sh
yonder sync delete my-project --server buildbox
```

Add `--yes` to delete the copy on `buildbox` and remove that server from the sync.

## Sync from several machines

On a server, Yonder keeps all copies from one machine in one directory, the data root, which is `~/yonder` by default. A second machine needs a data root of its own, because Yonder refuses to work in one that belongs to another machine. When you add the server on the second machine with `yonder server add`, pass a different one with `--root`, such as `--root "~/yonder-laptop"`.

## Start from an existing copy

A second checkout of a project has mostly the same files as the first. With `--base`, its copy starts from the copy that is on the server already, so those files don't have to go over the network again:

```sh
yonder sync create ./my-feature --server devbox --base my-project
```

Pass `--with-untracked` to include files that exist only on the server too, such as build output. Despite the option name, what git tracks doesn't matter here.

## Set up a server

A server needs an SSH server and the `yonder` program, built from the same commit as the one on your machine. The usual way is to build it on the server, as the [README](../README.md#install) shows. This section covers the other cases.

**Without Rust on the server.** On any machine that has Docker, `scripts/build-linux.sh` in a checkout of Yonder builds a binary for each processor architecture that Yonder supports. They run on every Linux system that Yonder supports. Copy the matching one to the server (use `yonder-linux-aarch64` for ARM64) and add the server:

```sh
bash scripts/build-linux.sh
scp target/linux/yonder-linux-x86_64 user@devbox.example.com:yonder.new
ssh user@devbox.example.com "mkdir -p bin && chmod +x yonder.new && mv yonder.new bin/yonder"
yonder server add devbox user@devbox.example.com --remote-command "~/bin/yonder"
```

**A Mac as a server.** Turn on Remote Login in System Settings under General and Sharing, and keep the Mac from sleeping. If you want to put the data root (where Yonder stores copies) in Documents, Desktop, Downloads or on another volume, also turn on "Allow full disk access for remote users" in the settings of Remote Login. If the Mac server doesn't have Rust, run `cargo build --release --locked` on another Mac with the same type of processor (Apple silicon or Intel), copy `target/release/yonder` to a temporary name on the server and move it into place as in the Linux commands above. You have to move the new binary into place rather than overwriting the old one, because macOS refuses to start a binary that was overwritten.

**Permissions above the data root.** On any server, Yonder refuses a data root (`~/yonder` by default) if other users can write to a directory above it. Some systems let your group write to directories that `mkdir` creates, so you may need to remove those write permissions on parent directories you create on the server. For `~/work/yonder`, for example, run `chmod go-w ~/work` on the server.

**A server name that already exists.** If a server named `devbox` is already configured, `yonder server add` refuses to add it again. Change its `remote_command` in the configuration file instead (`yonder server --help` shows where that file is).

## Update Yonder

Update your machine and each server together:

1. Run `yonder daemon stop` on your machine, because a running daemon stays on the old version and rejects commands from the new binary.
2. Replace the `yonder` binary on your machine and on each server. On a Mac, move the new one into place instead of overwriting the old one, because macOS refuses to start a binary that was overwritten.
3. Run `yonder sync list` to start the updated daemon and resume copying.

## Protect the server

**The sandbox.** On the server, Yonder runs the process that copies files inside a sandbox. That process can only change files inside the data root (where Yonder stores copies), and it can't start programs or open network connections. The sandbox limits the damage if Yonder has a bug, though it doesn't restrict the commands you run with `yonder exec`.

If the server can't provide the sandbox, Yonder refuses to start and tells you why. This can happen on Linux kernels before 6.2, although some of them have what the sandbox needs. From 5.8 on, Yonder also runs without it when you pass `--no-sandbox`, but a bug in Yonder can then access everything that your account on the server can. If you accept that risk, save this script on the server as `~/bin/yonder-no-sandbox`, replacing `~/.cargo/bin/yonder` with the path to `yonder` on the server, and run `chmod +x` on it:

```sh
#!/bin/sh
exec ~/.cargo/bin/yonder "$@" --no-sandbox
```

Then add the server with `--remote-command "~/bin/yonder-no-sandbox"`, or change `remote_command` in the configuration file if the server is already configured.

**A login that can only copy.** If you want a key or account used only by Yonder, the SSH server can restrict it to copying files, with no shell and no `yonder exec`. Run `yonder serve --help` for the SSH server configuration.

## Move or remove a server

**Moving a data root.** Move the data root directory on the server first, then update `root` in the configuration file (`yonder server --help` shows where that file is). You don't need to restart the daemon, and running `yonder flush` copies any changes you made while moving the directory.

**Removing a server that is gone for good.** `yonder sync list` shows which syncs use the server. Take it out of each of them with the first command below. If a sync has no other server, leave out `--server devbox` there, which deletes the whole sync. Then remove the server from your configuration with the second:

```sh
yonder sync delete my-project --server devbox --skip-unreachable --yes
yonder server remove devbox
```

**Deleting an orphan copy.** If a server has a copy that isn't linked to any sync on your machine, `yonder sync list` marks that copy as `orphan`. To delete it from the server:

```sh
yonder sync delete old-project --orphan devbox --yes
```

## Make it faster

For files of 1 MiB or more, Yonder sends only the parts that changed, while smaller files are sent whole. To cut down on copying, run `yonder sync status my-project` to see which files Yonder sends most often, and add any that the server doesn't need to `.yonderignore`.

On a fast network with high latency, a single SSH connection often can't use the full bandwidth. During a large transfer, Yonder therefore tries parallel SSH connections to the server, up to 8, and closes those that don't make the transfer faster or are no longer needed. You may notice the additional logins in the server's log, and each of these connections takes about 12 MiB of memory on the server. If one of them fails, the transfer continues without it.

Set `max_connections` to 1 if your SSH key requires a touch on each login, if the server or a firewall limits how often you can log in, or if your account allows only a few sessions. Yonder then copies everything over a single connection. Run `yonder server --help` to see how to set it.

Each `yonder exec` call opens a new SSH connection, and opening that connection can take longer than the command itself. You can set `exec_ready` to keep some connections open and ready, though any program running as your user can then execute commands on the server without a new login. Run `yonder server --help` to see how to set it.

## Use Yonder in scripts

**JSON output.** Pass `--json` to make a command print a single JSON document. `yonder exec` is the exception, because its output is that of your command. It prints only its own errors and warnings as JSON, on standard error. When handling errors, match on `error.code` rather than the error message, because message wording can change. Treat the `server_message` field as untrusted data, because it comes from the server.

**Exit codes.** `yonder exec` returns the exit code of the command it ran, 2 for invalid arguments, or 255 if Yonder itself failed.

**Untrusted arguments.** When passing untrusted text to `yonder exec`, put the command and its arguments after `--` so the shell on the server doesn't interpret them:

```sh
yonder exec my-project --server devbox -- ls -la -- "$name"
```

## Limits

- **File metadata.** Yonder copies each file's content, path and executable bit. On the server, a file's modification time is the time it was copied, and its owner is the user you connect as.
- **What isn't copied.** Yonder skips sockets, named pipes, devices and names that aren't valid Unicode. On Windows, it also skips junctions and symlinks to absolute paths. `yonder sync status` names the files it skipped.
- **Names that differ only in capitals.** A Mac server usually can't store both `Src` and `src`, so the flush fails with `name-clash` until you rename one.
- **Executable files on Windows.** Yonder checks git's index to see which files are executable. For a new script, run `git update-index --chmod=+x script.sh` after `git add`.
- **Edits that preserve size and timestamp.** If a program modifies a file without changing its size or modification time, only `yonder verify my-project` detects the change. Run `yonder flush my-project` afterwards to copy it.
- **Network drives.** Yonder doesn't watch network drives for changes, so run `yonder flush` or `yonder exec` after you edit files there.
- **Directories held open by watching.** While a sync is watched, you can't rename directories above the synced directory on Windows, or unmount its file system on Linux, until you run `yonder sync stop`.

## Find out what is wrong

Start with `yonder sync list`. When something is wrong with a sync, it reports the problem and says what to do about it. It also starts the daemon if that isn't running, and automatic copying with it.

| What you want to check | Where to look |
| --- | --- |
| Whether the server responds | `yonder server check devbox` |
| What differs between your machine and the server | `yonder sync status my-project` |
| What the daemon did | The log file at the path printed by `yonder daemon status` |

**A program isn't found.** If a program works when you log in to the server yourself, but `yonder exec` can't find it, the `PATH` setting for it is probably in `~/.bashrc` or `~/.zshrc`. Move that setting to `~/.profile`, to `~/.bash_profile` if that exists, or to `~/.zprofile` for zsh. Shell functions defined in those files are only available to `yonder exec` if they're exported.

**A flush doesn't finish.** If a flush hangs, run `yonder daemon restart` to cancel it. This interrupts everything else Yonder is currently doing.

**A server had a power cut.** Run `yonder flush` when it's back, because files from the last half minute can be empty or missing.

## Remove Yonder

First, note the paths that you'll need later. `yonder server list` shows the name, address and data root of each server, `yonder daemon status` prints the path of the log file (run `yonder daemon start` first if the daemon isn't running), and `yonder server --help` shows where the configuration file is. Also decide whether you want to keep the copies on your servers or delete them.

1. If you aren't keeping the copies on your servers, delete each sync with `yonder sync delete my-project --yes`, which deletes its copies and leaves the local directory alone. Without `--yes`, it shows what it would delete.
2. Remove the startup line or file if you added one under [Resume after a restart](#resume-after-a-restart), then stop the daemon with `yonder daemon stop`.
3. On each server, delete the `yonder` binary. If you aren't keeping the copies, also delete the data root, the directory that holds all copies from your machine.
4. On your machine, delete the `yonder` directory containing the log file, delete the `yonder` directory containing the configuration file, and then delete the `yonder` binary. Both `yonder` directories hold nothing but Yonder's own files.
