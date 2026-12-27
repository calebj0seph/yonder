#!/bin/sh
# Runs `ssh` with a test's own configuration file, and counts the connections.
[ "$1" = -V ] || echo connection >> "$YONDER_TEST_CONNECTIONS"
if [ -n "$YONDER_TEST_REFUSE_AND_WAIT" ]; then
  echo 'tester@devbox: Permission denied (publickey).' >&2
  exec sleep 20
fi
exec ssh -F "$YONDER_TEST_SSH_CONFIG" "$@"
