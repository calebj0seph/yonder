#!/usr/bin/env bash
# Creates new keys in /keys for the tests, and runs the SSH server.
set -eu
rm -f /etc/ssh/ssh_host_*
ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/ssh_host_ed25519_key
mkdir -p /keys
ssh-keygen -q -t ed25519 -N '' -f /keys/key
cp /keys/key.pub /etc/ssh/authorized_keys/tester
cp /keys/key.pub /etc/ssh/authorized_keys/twin
cp /keys/key.pub /etc/ssh/authorized_keys/noisy
cp /keys/key.pub /etc/ssh/authorized_keys/grouped
forced='restrict,command="/usr/local/bin/yonder serve --stdio --root ~/forced"'
for user in keyed keyed-linux keyed-windows; do
  echo "$forced $(cat /keys/key.pub)" > "/etc/ssh/authorized_keys/$user"
done
echo "yonder-test $(cat /etc/ssh/ssh_host_ed25519_key.pub)" > /keys/known_hosts
exec "$(command -v sshd)" -D -e
