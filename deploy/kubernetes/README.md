# Raftor on Kubernetes

An example deployment of the `account-node` server (issue #104):

- **`namespace.yaml`:** the `raftor` namespace.
- **`tls.yaml`:** mutual TLS from cert-manager. A self-signed CA issues one wildcard
  certificate that every pod shares. It names each pod
  (`*.raftor.raftor.svc.cluster.local`) and the headless service, which DNS discovery
  checks seeds against (ADR 0009). A shared certificate lets any pod speak for any other,
  which weakens the node identity check of #97. Issue one certificate per pod in
  production, for example with cert-manager's csi-driver.
- **`raftor.yaml`:**
  - A headless service that lists pods before they are ready, so a starting pod can find
    the others.
  - A StatefulSet of three replicas. Each pod:
    - advertises its own DNS name;
    - finds the others through `RAFTOR_DISCOVERY_DNS`;
    - keeps its node id and Raft log on a volume.
  - Ordinal 0 founds the cluster.
  - A stopping pod leaves the cluster and hands off its Shards first. The grace period is
    long enough for this.
- **`../account-node.Dockerfile`:** the image.

## Run it on kind

```sh
task k8s:e2e
```

The task needs docker, kind, kubectl and gh. It creates a throwaway kind cluster and
installs the latest cert-manager release. It then builds and loads the image and checks
two things:

- the three replicas form a cluster;
- scaling down to two moves the third replica's Shards before its pod stops.

Recent cert-manager releases need the Kubernetes of a recent kind. Set `KIND` to use
another kind binary.
