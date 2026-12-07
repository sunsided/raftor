#!/usr/bin/env bash
# Grain calls over TCP and over QUIC under packet loss (issue #103). Runs the ignored test
# grain_calls_under_packet_loss in a container, whose loopback interface drops packets
# with netem: once without loss, then with it. The loss hits TCP and QUIC alike, below
# both. Prints p50, p99 and the slowest call per transport.
# Usage: deploy/bench/quic-loss.sh [loss, such as 2%]
# Needs docker. Caches the build in the docker volumes raftor-bench-target and
# raftor-bench-cargo.
set -euo pipefail

loss=${1:-2%}
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
# The build image of the account-node image, pinned by digest there.
image=$(sed -n 's/^FROM \(rust:[^ ]*\) AS build$/\1/p' "$root/deploy/account-node.Dockerfile")

docker run --rm --cap-add NET_ADMIN \
  -v "$root:/src:ro" \
  -v raftor-bench-target:/target \
  -v raftor-bench-cargo:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/target \
  -e LOSS="$loss" \
  -w /src \
  "$image" sh -euc '
    apt-get update -qq >/dev/null && apt-get install -y -qq iproute2 >/dev/null
    bench() {
      cargo test --locked --release -q -p raftor --features quic --test it -- \
        --ignored --exact raft_tcp::grain_calls_under_packet_loss --nocapture 2>&1 \
        | grep -E "^(transport|tcp|quic) "
    }
    echo "== no loss"
    bench
    tc qdisc add dev lo root netem loss "$LOSS"
    echo "== $LOSS loss on loopback"
    bench
  '
