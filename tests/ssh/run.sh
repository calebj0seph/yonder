#!/usr/bin/env bash
# Runs the tests in tests/ssh.rs, which need an SSH server.
#
# Usage: bash tests/ssh/run.sh
#
# It needs Docker. It starts an SSH server in one Ubuntu and one Fedora container and runs the
# tests inside each. On Windows it then runs the tests on Windows too, with Windows' own ssh.exe
# against the Ubuntu container. It never uses your own SSH keys, configuration or agent.
set -u
cd "$(dirname "$0")/../.." || exit 1
export MSYS_NO_PATHCONV=1

temporary=$(mktemp -d)
clean_up() {
  docker rm -f "yonder-ssh-ubuntu-$$" "yonder-ssh-fedora-$$" >/dev/null 2>&1
  rm -r "$temporary"
}
trap clean_up EXIT

build() { # <distribution> <base image>
  git ls-files -z --cached --others --exclude-standard |
    tar --null --files-from - --create |
    docker build -q -t "yonder-ssh-test-$1" -f tests/ssh/Dockerfile --build-arg "BASE=$2" - &&
    docker run -d --name "yonder-ssh-$1-$$" -p 127.0.0.1::22 "yonder-ssh-test-$1"
}

test_in_container() { # <distribution> <base image>
  build "$1" "$2" || return 1
  docker exec "yonder-ssh-$1-$$" bash -c '
    until ssh-keyscan 127.0.0.1 2>/dev/null | grep -q .; do sleep 0.1; done
    YONDER_TEST_KEYS=/keys YONDER_TEST_PORT=22 ssh-tests --ignored'
}

test_on_windows() {
  local container="yonder-ssh-ubuntu-$$" address
  docker exec "$container" cat /keys/key > "$temporary/key" &&
    docker exec "$container" cat /keys/known_hosts > "$temporary/known_hosts" &&
    address=$(docker port "$container" 22) || return 1
  # `ssh.exe` refuses a key that another account can read.
  icacls "$(cygpath -w "$temporary/key")" /inheritance:r /grant:r "$USERNAME:F" >/dev/null || return 1
  YONDER_TEST_KEYS=$(cygpath -m "$temporary") YONDER_TEST_PORT=${address##*:} \
    cargo test --locked --test ssh -- --ignored
}

status=0
test_in_container ubuntu ubuntu:26.04 > "$temporary/ubuntu" 2>&1 & ubuntu=$!
test_in_container fedora fedora:45 > "$temporary/fedora" 2>&1 & fedora=$!
wait $ubuntu || status=1
wait $fedora || status=1
for distribution in ubuntu fedora; do
  echo "== $distribution"
  cat "$temporary/$distribution"
done
case $(uname) in
  MINGW* | MSYS*)
    echo "== windows"
    test_on_windows || status=1
    ;;
esac
exit $status
