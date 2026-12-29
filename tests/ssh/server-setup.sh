#!/usr/bin/env bash
# Creates the users and the commands that the tests expect on the SSH server.
set -eu
chmod +x /yonder/tests/ssh/ssh.sh
ln -s /target/debug/yonder /usr/local/bin/yonder

# `stranger` never gets an authorised key. The password `*` matches nothing, and unlike the
# default it does not lock the account. `limited` may try one key, which is not authorised.
# The SSH server forces a command for the group of `grouped`, and for the key of `keyed`. The two others like
# `keyed` have a data root for each system that runs the tests, because it belongs to one client. The home
# directory of `twin` stands for another machine.
for user in tester twin noisy stranger limited grouped keyed keyed-linux keyed-windows; do
  useradd --create-home --shell /bin/bash --password '*' "$user"
done
groupadd yonder-only
usermod --append --groups yonder-only grouped
echo 'echo "Welcome to the server"' > /home/noisy/.bashrc

mkdir -p "/opt/it's a \"\$HOME\" \\ copy" /home/tester/bin
ln -s /target/debug/yonder "/opt/it's a \"\$HOME\" \\ copy/yonder"
ln -s /target/debug/yonder /home/tester/bin/yonder-at-home

# A hello from protocol version 99: the length of the rest, the version, and "9.0.0".
cat > /usr/local/bin/yonder-newer <<'SCRIPT'
#!/bin/sh
printf '\000yonder\n\000\007\143\0059.0.0'
cat > /dev/null
SCRIPT
# A hello from our own protocol version, which is 1, that accepts the client. The message after it
# has the ID 7 and a kind that does not exist.
cat > /usr/local/bin/yonder-other-build <<'SCRIPT'
#!/bin/sh
printf '\000yonder\n\000\015\001\0050.1.0\000\001/\000\001\000'
printf '\000\000\000\002\007\011'
cat > /dev/null
SCRIPT
cat > /usr/local/bin/yonder-silent <<'SCRIPT'
#!/bin/sh
cat > /dev/null
SCRIPT
# Something else takes the input, so that nothing from the client reaches Yonder.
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
# These stand for accounts with another login shell.
cat > /usr/local/bin/yonder-with-zsh <<'SCRIPT'
#!/bin/sh
SHELL=$(command -v zsh) exec yonder "$@"
SCRIPT
cat > /usr/local/bin/yonder-with-dash <<'SCRIPT'
#!/bin/sh
SHELL=$(command -v dash) exec yonder "$@"
SCRIPT
# Hides everything that the helper says after its banner, which has 22 bytes.
cat > /usr/local/bin/yonder-mute-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
yonder "$@" | { dd bs=1 count=22 2>/dev/null; cat > /dev/null; }
SCRIPT
# Writes a file in the data root, and never sends the banner of the helper.
cat > /usr/local/bin/yonder-silent-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
touch "$3/login"
cat > /dev/null
SCRIPT
# Starts the helper only when the data root has the file `go`.
cat > /usr/local/bin/yonder-late-helper <<'SCRIPT'
#!/bin/sh
[ "$1" = exec-helper ] || exec yonder "$@"
touch "$3/login-$$"
until [ -e "$3/go" ]; do sleep 0.05; done
exec yonder "$@"
SCRIPT
# The data root is a symlink. Leads it to a copy between the flush and the start of the helper.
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
# `tester` may move these files, but not change their modes. It may not run the second one.
for file in script closed; do
  printf '#!/bin/sh\necho it runs\n' > "/srv/of-another-user/$file"
done
chmod 0755 /srv/of-another-user/script
chmod 0744 /srv/of-another-user/closed
chown stranger /srv/of-another-user/*
install --directory --mode 0300 --owner tester /srv/unreadable

# `stranger` leads `tester` to a directory that only `tester` can use.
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
# The tests fail to log in on purpose and connect at the same time, for which these limits
# would refuse the tests' address.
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
