#!/usr/bin/env bash
# Run the Kubernetes example on a throwaway kind cluster (issue #104):
#   1. three replicas form a cluster with mutual TLS from cert-manager;
#   2. scaling down to two moves the third replica's Shards before its pod stops.
# Usage: deploy/kubernetes/e2e.sh <cert-manager version, such as v1.2.3>
# Needs docker, kind and kubectl; set KIND to use another kind binary. Recent cert-manager
# releases need the Kubernetes of a recent kind. Deletes its cluster on exit.
set -euo pipefail

cert_manager=${1:?the cert-manager version}
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
cluster="raftor-e2e-$$"
context="kind-$cluster"
image=raftor/account-node:dev
kind=${KIND:-kind}
k() { kubectl --context "$context" "$@"; }

cleanup() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    kubectl --context "$context" -n raftor get pods -o wide 2>&1 || true
    kubectl --context "$context" -n raftor get events --sort-by=.lastTimestamp 2>&1 | tail -15 || true
    for pod in raftor-0 raftor-1 raftor-2; do
      echo "== log of $pod"
      kubectl --context "$context" -n raftor logs "$pod" 2>&1 | tail -30 || true
    done
  fi
  "$kind" delete cluster --name "$cluster" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Wait until `$2` holds, checking every 2 s for at most `$1` seconds.
wait_for() {
  local limit=$1; shift
  for _ in $(seq 1 $((limit / 2))); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  echo "timed out: $*" >&2
  return 1
}

# Every log of the pods named. Callers count matches with `grep -c`, which reads to the
# end: `grep -q` would end kubectl early with SIGPIPE, which pipefail reports as failure.
logs_of() {
  local pod
  for pod in "$@"; do
    k -n raftor logs "$pod" 2>/dev/null || true
  done
}

# Whether the logs of the pods `$2...` have a line matching `$1`.
logged() {
  local pattern=$1; shift
  [ "$(logs_of "$@" | grep -c -- "$pattern" || true)" -gt 0 ]
}

echo "== cluster $cluster"
"$kind" create cluster --name "$cluster" --wait 120s
k apply -f "https://github.com/cert-manager/cert-manager/releases/download/$cert_manager/cert-manager.yaml"
k -n cert-manager wait deploy --all --for=condition=Available --timeout=300s

echo "== image"
docker build -f "$root/deploy/account-node.Dockerfile" -t "$image" "$root"
"$kind" load docker-image "$image" --name "$cluster"

echo "== certificates"
k apply -f "$here/namespace.yaml"
# The cert-manager webhook may refuse until it serves.
wait_for 120 k apply -f "$here/tls.yaml"
k -n raftor wait certificate --all --for=condition=Ready --timeout=120s

echo "== three replicas"
k apply -f "$here/raftor.yaml"
for pod in raftor-0 raftor-1 raftor-2; do
  wait_for 300 logged '^joined ' "$pod"
  k -n raftor logs "$pod" | grep '^joined '
done

echo "== balancing gives raftor-2 Shards"
# The leader, whichever pod it is, logs each Handoff it completes with its target node.
third=$(k -n raftor logs raftor-2 | sed -n 's/^joined \([0-9]*\) .*/\1/p' | head -1)
moved_to_third() { logged "to=$third}.*handoff completed" raftor-0 raftor-1 raftor-2; }
wait_for 240 moved_to_third

echo "== scale down to two"
# A leaving node exits once it owns no Shard; only then does the leader commit its Leave
# and log it. So the Leave proves the Shards moved before the pod stopped.
k -n raftor scale statefulset raftor --replicas=2
removed() { logged "leaving node removed node=$third" raftor-0 raftor-1; }
wait_for 180 removed
wait_for 180 sh -c "! kubectl --context $context -n raftor get pod raftor-2"
echo "== passed: raftor-2 handed off its Shards and left before its pod stopped"
