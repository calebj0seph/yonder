# Using Yonder

Yonder copies directories to servers over SSH, keeps the remote copies up to date in real time while you edit, and lets you run commands in them. This guide covers daily use, setting up servers and troubleshooting common problems. The [README](../README.md) shows how to install Yonder and set up your first sync.

The examples here use a server called `devbox` and a sync called `my-project`.

## How Yonder works

You work on the **client**, the computer where you edit files and run `yonder` commands. A **server** is a computer that Yonder copies to over SSH.

A **sync** keeps a directory on the client, the **local directory**, up to date on one or more servers. The sync's directory on a server is its **remote copy**. Yonder copies in one direction only, from the local directory to the remote copies.

On a server, all remote copies of one client are in one directory, the **data root** (`~/yonder` by default). A remote copy has the same name as its sync:

```text
~/yonder/              the data root
├── my-project/        the remote copy of the sync `my-project`
├── my-feature/        the remote copy of another sync
└── .yonder/           Yonder's internal files
```

The internal files record which files in each remote copy came from the client.

The **daemon**, a background process on the client, does the copying. You don't start it yourself, because Yonder starts it when a command needs it. By default, the daemon watches the local directory of each sync, so a saved change usually reaches the servers immediately (within a second).

Bringing the remote copies up to date is called a **flush**. The daemon does it by itself. `yonder flush` does it when you ask and waits until every change has arrived, and `yonder exec` flushes before it runs a command in a remote copy.

A server needs no extra service or port for Yonder. `yonder` has to be installed there, and it runs only while the daemon is connected over `ssh`.

## What Yonder changes on a server

- **Changes go from the client to the servers.** When you change or delete a file in the local directory, Yonder does the same in every remote copy.
- **The client's version wins.** If a file that came from the client is changed or deleted on a server, Yonder overwrites it with the client's version the next time you run `yonder flush` or `yonder exec`.
- **Files that exist only on a server stay.** Yonder doesn't touch build output, for example.
- **Deleting the local directory deletes the whole directory on every server.** When you delete the local directory of an automatic sync (the default), Yonder deletes the whole remote copy on every server without asking. Everything in that directory goes, including build output and other files that never came from the client. Yonder does this so that short-lived directories, such as git worktrees, don't pile up on the servers. To keep the remote copies, [create the sync](#create-a-sync) with `--keep-remote`.

A remote copy is not a backup, because a file that you delete or damage on the client is deleted or damaged on the servers too.

## Set up a server

A server has to accept SSH logins from the client without a password prompt, and it needs Yonder installed. The README lists the [systems that Yonder supports](../README.md#requirements) and shows [how to install it](../README.md#install).

Install the same version on the client and on every server. Yonder tells you if two versions can't work together.

Then add the server on the client:

```sh
yonder server add devbox user@devbox.example.com --remote-command "~/.local/bin/yonder"
```

- `devbox` is the name that you choose for the server.
- `user@devbox.example.com` is the address, which can also be a host alias from your SSH configuration.
- `--remote-command` says where `yonder` is on the server (the quotes leave `~` for the server to expand). It defaults to `yonder` from the `PATH`.

`yonder server add` connects to the server first and only adds it if the connection was successful.

### Use a Mac as a server

In System Settings, open General, then Sharing, and turn on Remote Login.

Also prevent the Mac from sleeping. In System Settings, open Energy and turn on "Prevent automatic sleeping when the display is off". On a laptop, open Battery, then Options, and turn on "Prevent automatic sleeping on power adapter when the display is off".

If you want the data root in Documents, Desktop, Downloads or on another volume, also turn on "Allow full disk access for remote users" in the settings of Remote Login.

## Choose what is copied

Yonder copies everything in the local directory, including `.git` and hidden files. To leave files out, list them in a file called `.yonderignore` at the top of the local directory:

```gitignore
.git
output/
*.log
```

`.yonderignore` uses the syntax of `.gitignore`, and its patterns are case-sensitive (so `.env` doesn't match `.ENV`). Yonder doesn't read `.gitignore`.

What to list:

- **Everything that is built or installed on the server**, such as `output/` above. If `output/` isn't listed and the client has a file at the same path, Yonder replaces the file that the server built, or stops with `path-blocked` if the server had the file first.
- **Secrets that the server doesn't need**, such as `.env`. Yonder copies them like any other file. A secret that must never leave the client belongs outside the local directory, because anything that can edit `.yonderignore`, such as a coding agent, can take the pattern out, and Yonder then copies the file.

Write `.yonderignore` before you create the sync. If you add a pattern later, Yonder stops copying the files that it matches, but those that are already in a remote copy stay there. You can delete them yourself on each server, for example with `yonder exec my-project --server devbox "rm -r output"`.

### On a Windows client

Windows file systems have no executable bit, and Git for Windows usually checks a symlink out as a small text file that contains the target. So Yonder takes both from git's index, even if `.yonderignore` lists `.git`:

- **Executable files.** A file is executable on the server if git's index says so. For a new script, run `git update-index --chmod=+x script.sh` after `git add`. For directories synced from Windows clients, no file outside a git repository is executable on the server.
- **Symlinks.** For directories synced from Windows clients, Yonder creates a symlink on the server where git has a symlink with a relative target, instead of copying git's text file.

Yonder skips junctions and symlinks to absolute paths, because a path such as `C:\tools` means nothing on a Linux or macOS server. From a Linux or macOS client, a symlink to an absolute path is copied as it is, because the same path can exist on the server.

## Create a sync

To create a sync, name the local directory and the server:

```sh
yonder sync create ./my-project --server devbox
```

The sync gets the name of the local directory (`--name` chooses another one). Yonder creates the remote copy, here `~/yonder/my-project` on `devbox`, and copies the files in the background. After that, it watches the local directory and syncs the changes that it detects in real time.

To wait for the first copy, run `yonder flush my-project`. It copies every change that a server doesn't have yet, and returns when all of them have arrived.

Two options change how the sync behaves:

- **`--no-watch`** makes the sync manual. Yonder then doesn't watch the local directory, and copies changes only when you run `yonder flush` or `yonder exec`. Use it if the remote copies should change only when you say so.

  ```sh
  yonder sync create ./my-project --server devbox --no-watch
  ```

- **`--keep-remote`** keeps the remote copies when you delete the local directory. Use it if a remote copy has to outlive its local directory, for example because it holds results that you fetch later. Single files that you delete are still deleted on the servers, so run `yonder sync stop my-project` first if you delete the directory in several steps.

  ```sh
  yonder sync create ./my-project --server devbox --keep-remote
  ```

  Running the same command again turns the option on for a sync that already exists. `yonder sync start my-project --keep-remote=false` turns it off (add `--no-watch` for a manual sync, because `yonder sync start` otherwise makes the sync automatic).

## Start Yonder after a restart

After the client machine restarts, the daemon isn't running, so Yonder copies nothing until the daemon is started again (for example by running `yonder sync list`). The daemon then copies what you changed while it wasn't running. To have the daemon start by itself, run `yonder sync list` from a startup file.

On Linux and macOS, add this line to `~/.profile` (to `~/.bash_profile` if that exists, or to `~/.zprofile` for zsh):

```sh
(yonder sync list >/dev/null 2>&1 &)
```

On macOS, these files run when you open the first terminal window, so the daemon starts then.

On Windows, run this once in PowerShell. It creates a file that Windows runs whenever you sign in:

```powershell
Set-Content "$([Environment]::GetFolderPath('Startup'))\yonder.cmd" '@yonder sync list >nul 2>&1'
```

If your SSH key has a passphrase, the key has to be loaded in your SSH agent before `yonder sync list` runs.

## Run commands on a server

`yonder exec` flushes a sync to a server and then runs a command in the remote copy, using your login shell. For example, to run `make test` in the remote copy of `my-project` on `devbox`:

```sh
yonder exec my-project --server devbox "make test"
```

### Run steps that depend on each other

Every `yonder exec` starts with a flush, and that flush undoes any edit made on the server to a file from the client.

For example, say you run `./update-version.sh` in one `yonder exec` and `make test` in the next. If the script edits a file from the client, the second `yonder exec` replaces that file with the client's version before `make test` runs, so the test runs on the unedited file. To avoid this, run both commands in one `yonder exec`:

```sh
yonder exec my-project --server devbox "./update-version.sh && make test"
```

### Run a longer script

You can pass a script on stdin:

```sh
yonder exec my-project --server devbox < steps.sh
```

In PowerShell, pipe the file in:

```powershell
Get-Content -Raw steps.sh | yonder exec my-project --server devbox
```

## Find the remote copy

`yonder path` prints where a remote copy is on a server:

```sh
yonder path my-project --server devbox
```

```text
/home/user/yonder/my-project
```

You need that path to fetch a file from the remote copy, for example with `scp`. You can call `yonder path` inside the command:

```sh
scp "user@devbox.example.com:$(yonder path my-project --server devbox)/output/report.html" .
```

## Pause or stop the copying

A sync is automatic, manual or stopped:

| The sync is | What Yonder copies | How to set it |
| --- | --- | --- |
| Automatic (the default) | Every change, when you save it | `yonder sync start my-project` |
| Manual | Changes only when you run `yonder flush` or `yonder exec` | `yonder sync start my-project --no-watch` |
| Stopped | Nothing, and `yonder flush` and `yonder exec` refuse to run | `yonder sync stop my-project` |

To pause the copying, make the sync manual:

```sh
yonder sync start my-project --no-watch
```

You may want to do that while a long command runs on a server, so that the files it uses don't change when you save. To copy automatically again, run `yonder sync start my-project`, which also copies the changes that are still missing.

Stopping a sync doesn't delete anything, and you can resume it with `yonder sync start my-project` (add `--no-watch` if it was manual). To delete the remote copies, [delete the sync](#delete-a-sync).

`yonder sync list` shows whether each sync is automatic, manual or stopped, in the columns `STATE` and `WATCHED`:

```text
NAME         SERVER  STATE      WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-feature   devbox  connected  no       -                     /home/user/my-feature
my-project   devbox  connected  yes      5 s ago               /home/user/my-project
old-project  devbox  stopped    no       -                     /home/user/old-project
```

Here `my-project` is automatic (`yes` under `WATCHED`), `my-feature` is manual (`no`) and `old-project` is stopped.

## Delete a sync

To delete a sync and its remote copy on every server, run:

```sh
yonder sync delete my-project --yes
```

This deletes everything in the remote copies, including the files that exist only on the servers. The local directory stays.

Without `--yes`, the command deletes nothing and lists what it would delete:

```text
error: this would delete these directories and every file in them:
  devbox: ~/yonder/my-project
Nothing has been deleted

hint: Run the same command with `--yes` to delete them. The local directory is not deleted.
```

## Move, rename or delete the local directory

This table shows what happens to the remote copies when you rename, move or delete the local directory of a sync:

| What you do with the local directory | What happens to the remote copies |
| --- | --- |
| Rename it, or move it on the same drive | They stay. Yonder stops copying until you [give it the new path](#after-a-rename-or-a-move) |
| Move it to the recycle bin | They stay, and Yonder stops copying |
| Delete it for good, for example with `rm -r`, while the sync is automatic | Yonder deletes them together with the sync, unless the sync has `--keep-remote` (see [Create a sync](#create-a-sync)) |
| Move it to another drive while the sync is automatic | The same as deleting it, because the operating system copies the directory and then deletes the original |
| Delete it for good while the sync is manual or stopped, or while the daemon isn't running | They stay, even after you start the sync or the daemon again |

A sync whose local directory is missing shows as `local-root-missing` in `yonder sync list`. A new directory at the old path doesn't bring the sync back. [Delete the sync](#delete-a-sync) when you no longer need its remote copies.

On Windows, you can't rename a directory above the local directory of an automatic sync, so stop the sync first (see [Limits](#limits) for details).

### After a rename or a move

After you rename the local directory on the client, or move it on the same drive, tell Yonder the new path. Run `yonder sync create` with that path, the same name and the same servers:

```sh
yonder sync create ./new-name --name my-project --server devbox
```

This changes the path of the sync's local directory and keeps the existing remote copies.

## Copy to several servers

A sync can have more than one server. To have a directory that already syncs to `devbox` also sync to `buildbox`, [set up the new server](#set-up-a-server) and then run `yonder sync create` again with both servers:

```sh
yonder sync create ./my-project --server devbox --server buildbox
```

To take a server out of a sync, run `yonder sync delete` with that server, which also deletes the remote copy there:

```sh
yonder sync delete my-project --server buildbox --yes
```

The sync continues on its other servers. Leaving a server out of `yonder sync create` doesn't take it out of the sync. Yonder refuses that command and changes nothing.

## Use a server from several clients

A data root belongs to one client, and `yonder server add` refuses to use a data root on the server that belongs to another client. So if a second client uses the same account on a server, give the second client a data root of its own with `--root`:

```sh
yonder server add devbox user@devbox.example.com --root "~/yonder-second" --remote-command "~/.local/bin/yonder"
```

Each client has its own syncs and its own remote copies. Yonder doesn't carry changes from one client to another.

## Start from an existing remote copy

A new sync normally uploads every file. If most of those files are already on the server in another remote copy, `--base` makes the server copy them from there instead, which is much faster. The usual case is a new git worktree, because most of its files are the same as in the main checkout. For example, if `my-project` is the sync of the main checkout and `./my-feature` is a new worktree:

```sh
yonder sync create ./my-feature --server devbox --base my-project
```

Add `--with-untracked` to also copy the files that exist only in the remote copy of `my-project`, such as build output.

## Make it faster

- **Parallel SSH connections.** During a large transfer, Yonder opens parallel SSH connections to a server by itself, up to 8 (`max_connections` in the [configuration file](#configuration-and-internal-files) changes the limit). They help on a fast network with high latency, where a single SSH connection often can't use the full bandwidth.
- **Copy less.** `yonder sync status my-project` lists the files that Yonder has sent most often. Add the ones that the server doesn't need to `.yonderignore`.
- **Start `yonder exec` faster.** Each `yonder exec` opens a new SSH connection, which can take longer than the command itself. With `exec_ready = 2` under the server (`[servers.devbox]`) in the [configuration file](#configuration-and-internal-files), Yonder keeps two connections to that server open and ready. This is off by default, because it lets any program that runs as your user on the client run commands on the server without a new SSH login.

## Use Yonder in scripts

Every command takes `--json` and then prints one JSON document on stdout. For example, `yonder path my-project --server devbox --json` prints:

```json
{
  "path": "/home/user/yonder/my-project",
  "schema": 1
}
```

When a command fails, the document has an `error`, and the exit code isn't 0. For example, `yonder path nosuch --server devbox --json` prints:

```json
{
  "error": {
    "code": "sync-not-found",
    "hint": "Run `yonder sync list` to see your syncs.",
    "message": "there is no sync called `nosuch`"
  },
  "schema": 1
}
```

Match on `error.code`, whose values don't change, rather than on the message.

`yonder exec` is different, because its stdout belongs to your command:

- It exits with the exit code of the command, with 2 for invalid arguments, or with 255 if Yonder itself failed.
- With `--json`, it prints only its own errors and warnings as JSON, on stderr. The output of your command stays as it is.

### Pass text from a variable

The shell on the server parses a quoted command again, so text from a variable can run as extra commands. For example, say a script on the client puts a file name into a variable and passes it to `cat`:

```sh
name='notes.txt; echo this ran too'
yonder exec my-project --server devbox "cat $name"
```

```text
hello
this ran too
```

The server ran two commands. To pass the text as one argument, put the program and its arguments after `--`. The shell on the server then doesn't interpret them:

```sh
yonder exec my-project --server devbox -- cat "$name"
```

```text
cat: 'notes.txt; echo this ran too': No such file or directory
```

## Protect the server

On a server, the process that writes your files runs in a sandbox. It can change files only inside the data root, and it can't start programs or open network connections, which limits the damage that a bug in Yonder could do. The commands that you run with `yonder exec` are not in the sandbox.

### Run without the sandbox

If a server can't provide the sandbox, which can happen with a Linux kernel older than 6.2, Yonder refuses to connect and says why. As long as the kernel is 5.8 or later, Yonder can run without the sandbox (older kernels don't report mount IDs, which Yonder needs to be sure that it never follows a mount out of a remote copy).

A bug in Yonder can then reach everything that your account on the server can. If you accept that, save this script on the server as `~/.local/bin/yonder-no-sandbox` and run `chmod +x` on it:

```sh
#!/bin/sh
exec ~/.local/bin/yonder "$@" --no-sandbox
```

Then add the server with `--remote-command "~/.local/bin/yonder-no-sandbox"`. If the server is already added, change its `remote_command` in the [configuration file](#configuration-and-internal-files).

### Restrict a login to copying files

If you use an SSH key or an account only for Yonder, you can restrict it on the server to copying files, with no shell and no `yonder exec`. `yonder serve --help` shows you what SSH configuration you can set to do this. Its example expects `yonder` in `/usr/local/bin`, so install it there or change the path in the example.

## Configuration and internal files

On the client, Yonder keeps its configuration and its state in two directories:

| | Linux and macOS | Windows |
| --- | --- | --- |
| Configuration | `~/.config/yonder` (`$XDG_CONFIG_HOME/yonder` if that variable is set) | `%APPDATA%\yonder` |
| State | `~/.local/state/yonder` (`$XDG_STATE_HOME/yonder` if that variable is set) | `%LOCALAPPDATA%\yonder` |

Two files in these directories matter, so back up both:

- `config.toml` in the configuration directory has your servers and settings. You can edit it by hand.
- `syncs.json` in the state directory has your syncs, and the ID by which servers recognise the client. Yonder can't rebuild the file, and without it you have to delete every sync and create each one again.

For example, a `config.toml` with one server:

```toml
[servers.devbox]
destination = "user@devbox.example.com"
root = "~/yonder"
remote_command = "~/.local/bin/yonder"
```

On a server, Yonder's internal files are in `.yonder` in each data root. They record which files in each remote copy came from the client. Don't change or delete them, because Yonder can't rebuild that record, and without it you have to delete the sync and create it again.

## Update Yonder

Update the client and every server together:

1. On the client, run `yonder daemon stop`. This stops the daemon, which would otherwise keep running the old version. On Windows, the running daemon also keeps `yonder.exe` from being replaced.
2. Install the new version on the client and on every server, as the [README](../README.md#install) shows.
3. On the client, run `yonder sync list`, which starts the new daemon.

## Remove a server

Before you remove a server, deal with the syncs that use it. `yonder sync list` shows which syncs those are.

If a sync is only on this server, delete the sync. This deletes its remote copy, and the local directory stays:

```sh
yonder sync delete my-project --yes
```

If a sync has other servers too, take only this server out of it:

```sh
yonder sync delete my-project --server devbox --yes
```

Then remove the server from the configuration:

```sh
yonder server remove devbox
```

The program and the data root stay on the server. [Uninstall Yonder](#uninstall-yonder) explains how to remove them.

If you can't reach the server any more, for example because it no longer exists, add `--skip-unreachable`. Yonder then still tries to connect, and continues without the server when that fails:

```sh
yonder sync delete my-project --server devbox --skip-unreachable --yes
yonder server remove devbox
```

Leave out `--server devbox` only if the sync has no other server, because the command then deletes the sync on every server.

## Uninstall Yonder

These commands delete everything that belongs to Yonder, including the remote copies, so you don't have to delete your syncs first.

First list your servers, because you need the data root of each one for the last step:

```sh
yonder server list
```

Then, on a Linux or macOS client, stop the daemon and delete the configuration, the state and the program (the first two are [other directories](#configuration-and-internal-files) if `$XDG_CONFIG_HOME` or `$XDG_STATE_HOME` is set):

```sh
yonder daemon stop
rm -rf ~/.config/yonder ~/.local/state/yonder ~/.local/bin/yonder
```

On a Windows client, do the same in PowerShell:

```powershell
yonder daemon stop
Remove-Item -Recurse -Force -LiteralPath "$env:APPDATA\yonder", "$env:LOCALAPPDATA\yonder", "$env:LOCALAPPDATA\Programs\yonder"
```

On each server, delete the program and the data root (`~/yonder` unless the list showed another one). This deletes every remote copy on that server with everything in it, so check first that nothing else is in the data root. Keep the program if another client still uses the server:

```sh
rm -rf ~/yonder ~/.local/bin/yonder
```

If you added a line or a file under [Start Yonder after a restart](#start-yonder-after-a-restart), remove that too. On Windows, the installation also added `%LOCALAPPDATA%\Programs\yonder` to your `PATH`, and you can remove that entry in the Windows settings for environment variables.

## When something is wrong

Start with `yonder sync list`. When something is wrong with a sync, it prints a warning below the table, with a hint that says what to do. For example, when a server can't be reached:

```text
NAME        SERVER  STATE         WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-project  devbox  disconnected  yes      -                     /home/user/my-project

warning: devbox: the connection closed before Yonder answered. `ssh` printed:
  ssh: connect to host devbox.example.com port 22: Connection refused
hint: Check that `ssh user@devbox.example.com` connects. Then run `yonder server check devbox`.
```

`yonder sync list --help` explains every state.

These commands tell you more:

| To find out | Run |
| --- | --- |
| Whether a server responds | `yonder server check devbox` |
| What differs between the local directory and its remote copies | `yonder sync status my-project` |
| What the daemon did | `yonder daemon status`, which prints the path of the log |

### `yonder exec` doesn't find a program

`yonder exec` runs your login shell on the server without a terminal. That shell reads `~/.profile` (`~/.bash_profile` if that exists, or `~/.zprofile` for zsh) and skips `~/.bashrc` and `~/.zshrc`. So a program that you find when you log in yourself can be missing in `yonder exec`.

For example, if `~/.bashrc` on the server has a line like this one, move the line to `~/.profile`:

```sh
export PATH="$HOME/tools/bin:$PATH"
```

### The data root belongs to another client

Yonder says this when another client already uses the data root on the server. Give this client [a data root of its own](#use-a-server-from-several-clients).

A client that has lost its list of syncs, for example because you reinstalled the system, gets the same error, because the server sees a new client. If no other client uses the data root, delete `.yonder/client.json` in it on the server. Then run `yonder server check devbox`, or `yonder server add` again if the server is no longer in the configuration. `yonder sync list` now shows the old remote copies as `orphan`, and you can delete each of them:

```sh
yonder sync delete my-project --orphan devbox --yes
```

### A flush doesn't finish

Run `yonder daemon restart` to cancel the flush. This also ends every other running flush and every `yonder exec` command.

### A server has lost power

Files that arrived shortly before a power cut can be empty or damaged on the server, and `yonder flush` can report them as up to date. Run `yonder verify` when the server is back, because it reads every file. The next flush then copies the damaged files again:

```sh
yonder verify my-project
yonder flush my-project
```

### Parallel SSH connections log in too often

Each of the [parallel SSH connections](#make-it-faster) logs in to the server. If your SSH key requires a touch on each login, or if the server or a firewall limits logins or sessions, add `max_connections = 1` at the top of the [configuration file](#configuration-and-internal-files). Yonder then copies over a single SSH connection to each server. Each `yonder exec` still opens a connection of its own.

## Limits

- **What Yonder copies of a file.** Yonder copies a file's content, path and executable bit. On the server, the file's modification time is the time it was copied, and its owner is the user that you log in as.
- **What isn't copied.** Yonder skips sockets, named pipes, devices and names that aren't valid Unicode. `yonder sync status my-project` lists everything that it skipped.
- **Network drives.** Yonder can't watch a local directory on a network drive, because network drives don't reliably report changes. Run `yonder flush` or `yonder exec` after you edit files there.
- **A file that changes without a new size or modification time.** Yonder reads a file again only when its size or its modification time has changed. If a tool rewrites a file with the same size and then restores the old modification time, a flush never notices. Only `yonder verify my-project` does, because it reads every file. Run it first, and the next `yonder flush my-project` copies the file.
- **Directories above the local directory.** Yonder keeps the local directory of an automatic sync open, so that it can tell a deleted directory from a moved one. While the directory is open, Windows doesn't let you rename the directories above it, and Linux doesn't let you unmount its file system. `yonder sync stop my-project` closes it.
