# Image containing an SSH server, `yonder` and the tests that connect to it, built by `run.sh`.
ARG BASE

FROM rust:1.101-slim-trixie AS build
WORKDIR /yonder
COPY . .
RUN --mount=type=cache,id=yonder-ssh-test-target,target=/target \
    --mount=type=cache,id=yonder-ssh-test-registry,target=/usr/local/cargo/registry \
    export CARGO_TARGET_DIR=/target \
    # Cargo checks timestamps, and the shared cache can hold a newer build from different sources.
    && find build.rs src tests -name '*.rs' -exec touch {} + \
    && cargo test --locked --no-run --test ssh 2>&1 | tee /tmp/log \
    && mkdir /built \
    && cp /target/debug/yonder /built/yonder \
    && cp "$(sed -n 's/.*Executable tests.*(\(.*\))/\1/p' /tmp/log)" /built/ssh-tests

FROM $BASE
RUN if command -v apt-get; then \
      apt-get update -qq && apt-get install -yqq openssh-server make zsh dash; \
    else \
      dnf install -yq openssh-server openssh-clients procps-ng zsh dash make /usr/bin/script; \
    fi >/dev/null
COPY tests/ssh /yonder/tests/ssh
# Cargo compiles the path to `yonder` into the test binary.
COPY --from=build /built/yonder /target/debug/yonder
COPY --from=build /built/ssh-tests /usr/local/bin/ssh-tests
RUN bash /yonder/tests/ssh/server-setup.sh
CMD ["bash", "/yonder/tests/ssh/server-start.sh"]
