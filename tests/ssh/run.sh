#!/usr/bin/env bash
# Runs the tests in tests/ssh.rs, which need an SSH server.
#
# Usage: bash tests/ssh/run.sh
#
# It needs Docker. It starts an SSH server in one Ubuntu and one Fedora container and runs the
# tests inside each. A second Ubuntu container blocks Landlock's system calls, as if the kernel had
# no Landlock. On Windows it also runs the tests on Windows, with Windows' own ssh.exe against the
# first Ubuntu container. It never uses your own SSH keys, configuration or agent.
set -u
cd "$(dirname "$0")/../.." || exit 1
export MSYS_NO_PATHCONV=1

temporary=$(mktemp -d)
clean_up() {
  # A job that is still building would start its container after the clean-up.
  wait
  docker rm -f "yonder-ssh-ubuntu-$$" "yonder-ssh-fedora-$$" "yonder-ssh-no-landlock-$$" \
    >/dev/null 2>&1
  rm -r "$temporary"
}
trap clean_up EXIT

# Lets the tests mount something in a sync's directory.
can_mount=(--cap-add SYS_ADMIN --security-opt apparmor=unconfined)

# Starts a container, and waits until its SSH server answers.
start() { # <image> <container> [option...]
  docker run -d --name "yonder-ssh-$2-$$" -p 127.0.0.1::22 "${@:3}" "$1" &&
    docker exec "yonder-ssh-$2-$$" bash -c \
      'until ssh-keyscan 127.0.0.1 2>/dev/null | grep -q .; do sleep 0.1; done'
}

# Prints the ID of the image, because another run of this script can give the name to its own image.
build() { # <distribution> <base image>
  git ls-files -z --cached --others --exclude-standard |
    tar --null --files-from - --create |
    docker build -q -t "yonder-ssh-test-$1" -f tests/ssh/Dockerfile --build-arg "BASE=$2" -
}

run_tests() { # <container> <test argument>...
  docker exec -e YONDER_TEST_KEYS=/keys -e YONDER_TEST_PORT=22 "yonder-ssh-$1-$$" \
    ssh-tests --ignored "${@:2}"
}

start_ubuntu() {
  local image
  image=$(build ubuntu ubuntu:26.04) && start "$image" ubuntu "${can_mount[@]}" &&
    start "$image" no-landlock --security-opt seccomp=tests/ssh/without-landlock.json
}

test_on_ubuntu() {
  run_tests ubuntu --skip without_landlock
}

test_without_landlock() {
  run_tests no-landlock without_landlock
}

test_on_fedora() {
  local image
  image=$(build fedora fedora:45) && start "$image" fedora "${can_mount[@]}" &&
    run_tests fedora --skip without_landlock
}

test_on_windows() {
  local container="yonder-ssh-ubuntu-$$" address
  docker exec "$container" cat /keys/key > "$temporary/key" &&
    docker exec "$container" cat /keys/known_hosts > "$temporary/known_hosts" &&
    address=$(docker port "$container" 22) || return 1
  # `ssh.exe` refuses a key that another account can read.
  icacls "$(cygpath -w "$temporary/key")" /inheritance:r /grant:r "$USERNAME:F" >/dev/null || return 1
  YONDER_TEST_KEYS=$(cygpath -m "$temporary") YONDER_TEST_PORT=${address##*:} \
    cargo test --locked --test ssh -- --ignored --skip without_landlock
}

in_background() { # <function>
  "$1" > "$temporary/$1" 2>&1 &
  names+=("$1")
  processes+=($!)
}

in_background test_on_fedora
start_ubuntu > /dev/null || exit 1
in_background test_on_ubuntu
in_background test_without_landlock
case $(uname) in
  MINGW* | MSYS*) in_background test_on_windows ;;
esac

status=0
for index in "${!names[@]}"; do
  wait "${processes[index]}" || status=1
  echo "== ${names[index]}"
  cat "$temporary/${names[index]}"
done
exit $status
