#!/usr/bin/env bash
# Creates the users and the commands that the tests expect on the SSH server.
set -eu
chmod +x /yonder/tests/ssh/ssh.sh
ln -s /target/debug/yonder /usr/local/bin/yonder

# Password `*` matches nothing and, unlike the default, does not lock the account. `stranger` never
# gets an authorised key, and `limited` may try one key, which is not authorised. The SSH server
# forces a command for `grouped`'s group and for `keyed`'s key. `keyed-linux` and `keyed-windows`
# work like `keyed`, giving each OS running the tests its own data root because a data root belongs
# to one client. `twin`'s home directory stands in for another machine.
for user in tester twin noisy stranger limited grouped keyed keyed-linux keyed-windows; do
  useradd --create-home --shell /bin/bash --password '*' "$user"
done
groupadd yonder-only
usermod --append --groups yonder-only grouped
echo 'echo "Welcome to the server"' > /home/noisy/.bashrc

mkdir -p "/opt/it's a \"\$HOME\" \\ copy" /home/tester/bin
ln -s /target/debug/yonder "/opt/it's a \"\$HOME\" \\ copy/yonder"
ln -s /target/debug/yonder /home/tester/bin/yonder-at-home

# Sends a hello for protocol version 99: magic, body length, version 99 and software version "9.0.0".
cat > /usr/local/bin/yonder-newer <<'SCRIPT'
#!/bin/sh
printf '\000yonder\n\000\007\143\0059.0.0'
cat > /dev/null
SCRIPT
# Sends a protocol version 1 hello that accepts the client, then a message with ID 7 and an unknown kind in
# the first piece of the stream.
cat > /usr/local/bin/yonder-other-build <<'SCRIPT'
#!/bin/sh
printf '\000yonder\n\000\017\001\0050.1.0\000\001/\000\001\000\000\000'
printf '\000\010\000\000\000\000\000\002\007\011'
cat > /dev/null
SCRIPT
cat > /usr/local/bin/yonder-silent <<'SCRIPT'
#!/bin/sh
cat > /dev/null
SCRIPT
# Replaces `yonder`'s standard input with an idle pipe so nothing from the client reaches `yonder`.
cat > /usr/local/bin/yonder-deaf <<'SCRIPT'
#!/bin/sh
sleep 30 | yonder "$@"
SCRIPT
cat > /usr/local/bin/yonder-without-agent <<'SCRIPT'
#!/bin/sh
[ -z "$SSH_AUTH_SOCK" ] || { echo 'found a forwarded agent' >&2; exit 1; }
exec yonder "$@"
SCRIPT
cat > /usr/local/bin/yonder-without-sandbox <<'SCRIPT'
#!/bin/sh
exec yonder "$@" --no-sandbox
SCRIPT
# Simulate accounts whose login shell is `zsh` or `dash`.
cat > /usr/local/bin/yonder-with-zsh <<'SCRIPT'
#!/bin/sh
SHELL=$(command -v zsh) exec yonder "$@"
SCRIPT
cat > /usr/local/bin/yonder-with-dash <<'SCRIPT'
#!/bin/sh
SHELL=$(command -v dash) exec yonder "$@"
SCRIPT
# Discards all output from the helper after its 22-byte banner.
cat > /usr/local/bin/yonder-mute-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
yonder "$@" | { dd bs=1 count=22 2>/dev/null; cat > /dev/null; }
SCRIPT
# Creates a file in the data root and never sends the helper's banner.
cat > /usr/local/bin/yonder-silent-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
touch "$3/login"
cat > /dev/null
SCRIPT
# Waits until `go` exists in the data root before starting the helper.
cat > /usr/local/bin/yonder-late-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
touch "$3/login-$$"
until [ -e "$3/go" ]; do sleep 0.05; done
exec yonder "$@"
SCRIPT
# Points the data root symlink at a copy between the flush and starting the helper.
cat > /usr/local/bin/yonder-moving-root <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
until grep -qs new "$3/my-project/file"; do sleep 0.05; done
sleep 1
ln -sfn "$3-copy" "$3"
exec yonder "$@"
SCRIPT
chmod +x /usr/local/bin/yonder-*
mkdir --mode 0777 /srv/of-another-user
# `tester` can move these files but cannot change their modes, and cannot execute `closed`.
for file in script closed; do
  printf '#!/bin/sh\necho it runs\n' > "/srv/of-another-user/$file"
done
chmod 0755 /srv/of-another-user/script
chmod 0744 /srv/of-another-user/closed
chown stranger /srv/of-another-user/*
install --directory --mode 0300 --owner tester /srv/unreadable

# Paths where `stranger` owns a directory or symlink pointing to a directory only `tester` can access.
install --directory --mode 0700 --owner tester /home/tester/private
mkdir /srv/of-stranger /srv/links
ln -s /home/tester/private /srv/of-stranger/link
ln -s /home/tester/private /srv/links/of-stranger
chown --no-dereference stranger /srv/of-stranger /srv/links/of-stranger

mkdir -p /run/sshd /etc/ssh/authorized_keys
cat > /etc/ssh/sshd_config <<'CONFIG'
HostKey /etc/ssh/ssh_host_ed25519_key
AuthorizedKeysFile /etc/ssh/authorized_keys/%u
PasswordAuthentication no
KbdInteractiveAuthentication no
# The tests intentionally fail logins and connect concurrently, which would otherwise trip these
# limits and reject test connections.
PerSourcePenalties no
MaxStartups 100:30:100
Match User limited
  MaxAuthTries 1
Match Group yonder-only
  ForceCommand /usr/local/bin/yonder serve --stdio --root ~/forced
  DisableForwarding yes
  PermitTTY no
  PermitUserRC no
CONFIG
