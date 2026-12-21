# Nervix Kubernetes Operator

First-pass Rust operator for managing Nervix clusters with kube-rs.

The operator watches namespaced `NervixCluster` resources across the Kubernetes
cluster. Each custom resource owns one Nervix application cluster and reconciles:

- a headless service for stable StatefulSet pod DNS
- a ClusterIP service for in-cluster clients
- optional bootstrap and per-node NodePort services for gRPC and web console local access
- one-time, Secret-backed initialization of the `default` user
- one-time commitment of the cluster parameters a new cluster requests
- the cluster's interconnect CA and a certificate for every node, in two Secrets, and the
  renewal of each running node's certificate without a restart
- a StatefulSet with one PVC per Nervix node
- status with desired/ready replica counts and per-node advertised addresses

This mirrors the static manifest `kube/resources/nervix.yaml` in the
[Nervix repository](https://github.com/nervix-io/nervix), but makes the cluster
name, image, replica count, node tags, storage, resource requests, and NodePorts declarative.

## Local development

```sh
cargo check
cargo run -- crd
cargo run -- run
```

Install the CRD and starter RBAC/deployment:

```sh
kubectl apply -f deploy/crd.yaml
kubectl apply -f deploy/operator.yaml
kubectl apply -f examples/nervix-cluster.yaml
```

Or install the operator with Helm:

```sh
helm upgrade --install nervix-k8s-operator ./charts/nervix-k8s-operator \
  --namespace nervix-system \
  --create-namespace
```

The default operator image is `ghcr.io/nervix-io/nervix-k8s-operator:latest`.
Nervix's Docker Build moves it together with the server's `al2023-latest`, and
only to a pair it deployed together on amd64 and arm64
([Deployment Qualification](https://github.com/nervix-io/nervix/blob/main/docs/src/installation-kubernetes.md#deployment-qualification)).
This repository's Docker Build never moves `latest`. It publishes
`main-<revision>` once for every main revision, and `cu-<task>-<architecture>`
for a task branch, which a Nervix pull request with a branch of the same name
deploys. For minikube smoke tests, `just minikube-test` pulls the default
image and loads it into the cluster before installing the chart.

With local access enabled, the shared entry service exposes gRPC on NodePort
`31390` and the web console on NodePort `31420`. Per-node NodePorts are used as
the advertised direct endpoints after the server redirects clients to the leader.

## Example

```yaml
apiVersion: nervix.io/v1alpha1
kind: NervixCluster
metadata:
  name: nervix
  namespace: nervix
spec:
  image: ghcr.io/nervix-io/nervix:al2023-latest
  replicas: 3
  clusterId: nervix-kube
  nodeTags:
    pool: general
    zone: local
  nodes:
    - name: node-2
      tags:
        pool: analytics
        role: data jobs
  initialClusterParameters:
    runtimeStateReplicaCount: 2
  initialUserPasswordSecretRef:
    name: nervix-initial-password
    key: password
  localAccess:
    enabled: true
```

Create `nervix-initial-password` in the same namespace before creating the
cluster. The example manifest includes a development Secret whose password is
`nervix-development-password`; replace it for any non-development deployment.
Nervix accepts a password of at least 15 characters and at most 128 bytes, and a
bootstrap node given any other refuses to start; see
[The Password Profile](https://docs.nervix.io/snapshot/cryptography.html#the-password-profile).

For a new cluster with `initialUserPasswordSecretRef`, the operator
starts only pod 0 with `NERVIX_INITIAL_USER_PASSWORD`. A bootstrap-only
readiness probe authenticates with that password, proving that Nervix committed
the `default` user. The operator then commits the requested
[cluster parameters](#cluster-parameters), restarts pod 0 without the password,
waits for the clean revision to become ready, and only then scales to
`spec.replicas`. The initialization phase is exposed as
`status.initializationPhase`.

Multiple Nervix clusters are controlled by creating multiple `NervixCluster`
objects, usually in separate namespaces or with distinct names in the same
namespace.

## Node tags

`spec.nodeTags` gives every node the same starting set of tags. Each entry in `spec.nodes`
adds tags or replaces values for one Nervix node. Names follow pod order, so pod `nervix-0`
runs `node-1` and pod `nervix-1` runs `node-2`. In the example, every node has `zone=local`.
The second node has `pool=analytics` and `role=data jobs`, while the other nodes have
`pool=general`.

Keys start with a lower-case ASCII letter or digit and contain up to 63 bytes of those
characters or `.`, `_` and `-`. Values are strings of 1 to 255 bytes without commas,
control characters or line separators. A node can have up to 64 tags after its overrides.
The `NodeTagsValid` condition identifies an invalid tag, and the operator skips applying
that configuration until it is corrected.

Changing the effective tags updates the pod template and rolls the StatefulSet. Nervix
announces the new tags as each node restarts. Run `SHOW NODES FORMAT JSON;` to inspect
the committed tags.

## Cluster parameters

A Nervix cluster commits its cluster parameters, such as `RUNTIME_STATE_REPLICA_COUNT`, once
through Raft, and every node reads them from that record. Options that seed them
are accepted only on the first start of a new cluster, every later start refuses
them, and `ALTER CLUSTER SET` changes them. The operator therefore starts every
pod, pod 0 included, without a cluster parameter option. Restarting a pod,
recreating it on its persistent volume, rolling the StatefulSet and scaling it
change no parameter.

Request the parameters a new cluster starts with in
`spec.initialClusterParameters`:

```yaml
spec:
  initialUserPasswordSecretRef:
    name: nervix-initial-password
    key: password
  initialClusterParameters:
    runtimeStateReplicaCount: 2
```

`runtimeStateReplicaCount` is `RUNTIME_STATE_REPLICA_COUNT`: how many nodes besides its owner hold a
replica of each piece of runtime state. A parameter the request leaves out
keeps the server's default. The shipped three-node example requests two
replicas, so each piece of runtime state is replicated to both other nodes.

The bootstrap node commits the server's defaults when it creates the cluster.
Once pod 0 accepts the initial password, and before the operator removes it,
the operator reads the committed values with `DESCRIBE CLUSTER` through pod 0's
`nervix-cli` and commits every requested value that differs with one
`ALTER CLUSTER SET`. The committed values decide the outcome, so an
initialization that resumes after pod 0 or the operator restarted commits each
requested value once. Until the values are committed, the cluster stays
initializing and the operator tries again every 10 seconds. The operator
records what it committed in `status.initialClusterParameters`, and the
`InitialClusterParametersCommitted` condition reports on the request:

| Reason | Status | Meaning |
| --- | --- | --- |
| `Pending` | `False` | The cluster is initializing; the operator commits the request once pod 0 accepts the initial password. |
| `Uncommitted` | `False` | The latest attempt left a value uncommitted, for the reason in the message. The operator tries again while the cluster initializes. |
| `Committed` | `True` | The operator committed the request while the cluster initialized. |
| `ChangedAfterInitialization` | `False` | The request differs from what the operator committed. The operator changes no parameter of an initialized cluster. |
| `InitializationNotRequested` | `False` | The cluster has no `initialUserPasswordSecretRef`, so the operator does not initialize it and commits nothing. |

Change a running cluster's parameters with `ALTER CLUSTER SET`, for example
through the bootstrap NodePort, and read them with `DESCRIBE CLUSTER`, which
reports the committed values and each node's running values:

```sh
nervix-cli --server http://<node-address>:31390 \
  --command 'ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1;'
```

The operator runs `nervix-cli` in pod 0, so its ClusterRole lets it exec into
pods. A refused parameter change leaves the cluster initializing, with the
refusal in the condition.

## Node resources

Each Nervix node checks its memory limit and its data volume before it starts,
in its [startup preflight](https://docs.nervix.io/snapshot/capacity-planning.html#what-a-node-needs-to-start),
and refuses to start when they cannot hold its configuration:

- its memory limit must hold the node's memory budgets, about 2.3 GiB with the
  default settings;
- its data volume must be at least as large as each of its storage quotas,
  16 GiB for extracted resources by default.

The defaults meet both checks: `resources.memoryLimit` is `3Gi`, with a
`resources.memoryRequest` of `512Mi`, and `storage` is `20Gi`. With a smaller
memory limit or volume every pod exits, and the refusal names the check and the
values involved. It is the end of the pod's log, and `kubectl describe pod`
shows it as the container's last termination message.

## Stopping a node

When Kubernetes stops a pod, for a rolling update or a scale-down, it sends
`SIGTERM`, and the node shuts down gracefully. The operator starts every node
with `--shutdown-timeout 600s`, which bounds how long the node's work may take
to move to the other nodes, and gives each pod a termination grace period of
720 seconds: the shutdown timeout and two more minutes for the node to save its
state and tear down. So the kubelet's `SIGKILL` does not cut a working shutdown
short. Nervix puts no limit of its own on the save, so a save that never ends,
for example on a disk that stops answering, is still ended by that `SIGKILL`. A
normal shutdown ends well before the timeout; a node that reaches it reports a
cluster disruption in its log.
[Shutdown And Recovery](https://docs.nervix.io/snapshot/shutdown.html) describes
what a node does in that time.

If a vital service fails, Nervix gives the whole fatal shutdown 30 seconds by
default. To give every new node process in a cluster 45 seconds, use a server
image that supports fatal shutdown and set the cluster's pod startup option.

```yaml
spec:
  fatalShutdownTimeoutSeconds: 45
```

Use whole seconds. Zero requests immediate exit, and removing the field
restores the server default at the next rollout. The 600-second planned move
timeout and the 720-second Kubernetes termination grace period have their own
purposes and settings.

## Interconnect certificates

Nervix nodes authenticate their node-to-node traffic with mutual TLS. For each
`NervixCluster`, the operator generates a CA and keeps it in the Secret
`<name>-interconnect-ca`, which only the operator reads. It issues every node a
certificate signed by that CA into the Secret `<name>-interconnect-tls`, which
the pods mount read-only. Each certificate names its node in the identity URI
`nervix://cluster/<cluster-id>/node/node-<n>` and names the pod's host name in
the headless service, which the node advertises to its peers. The operator's
ClusterRole therefore lets it get, create and patch Secrets.

A node certificate is valid for a year. The operator issues it again 30 days
before it expires, or as soon as it no longer names its node or was signed by
another CA. The CA is valid for ten years. Deleting `<name>-interconnect-ca`
makes the operator generate a new CA and issue every node a new certificate.
Until every node has loaded its new credentials, nodes that trust different CAs
refuse each other's connections.

### Managed renewal

A node reads its credentials as it starts and again only when its Nervix
process receives `SIGHUP`; it watches no file. So the operator finishes every
renewal itself, pod by pod, without a restart. On every reconciliation it
checks each running node:

1. It connects to the node's interconnect port, 47395, on the pod's IP and reads
   the certificate the node presents, ending the TLS handshake as soon as the
   node has presented it, so it needs no credentials of its own. A node that
   presents the certificate the operator wrote for it is current, and the
   operator never signals it.
2. Otherwise it reads `ca.pem` and the node's `node-<n>.crt` in the pod and
   compares them with what it wrote. The kubelet projects a changed Secret into
   each pod on its own schedule, so until the renewed files have reached the pod
   the operator does not signal it and checks again every 10 seconds. It never
   reads a private key.
3. It reads which signals the pod's process 1, the Nervix server, catches. A
   server image without a `SIGHUP` handler is an earlier image, which reads its
   interconnect files on its own, so the operator does not signal it.
4. It records the signal in `status.credentialReloads`, with the pod's UID and
   the SHA-256 fingerprint of the certificate, and then sends the process
   `SIGHUP` with `kill -HUP 1`. A record survives an operator restart, and a
   repeated reconciliation finds it, so the operator signals a pod for a
   certificate at most once a minute.

A later reconciliation reads the certificate the node presents again. A node
that still presents another certificate a minute after its signal refused or
missed the reload: a node keeps every file it had when any file it reads is
invalid, and its log names the input it refused. The operator reports the node
and signals it again, at most once a minute, so the node adopts its certificate
once that input is corrected. A record applies only to the pod and the
certificate it names: a pod that is replaced reads the renewed files as it
starts, and a newer certificate starts a new renewal.

The `InterconnectCredentialsCurrent` condition reports on the running nodes,
and its message names each node that waits:

| Reason | Status | Meaning |
| --- | --- | --- |
| `Current` | `True` | Every running node presents the certificate the operator wrote for it. |
| `AwaitingProjection` | `False` | The renewed files have not reached a node's pod yet. |
| `AwaitingAdoption` | `False` | A node does not present its certificate yet: it was signalled, runs an image that reloads on its own, is starting, or could not be checked. |
| `NotAdopted` | `False` | A node still presented another certificate a minute after `SIGHUP`. |
| `Unverified` | `Unknown` | The operator could not list the cluster's pods, for example because its ClusterRole predates the pods rule, so it checked no node. |

The operator must reach each pod's interconnect port, so a NetworkPolicy that
isolates the Nervix pods must admit it on port 47395. Its ClusterRole lets it
get and list pods and exec into them. Apply the current CRD when you upgrade the
operator: a CRD without `status.credentialReloads` drops the records, and the
operator then logs a warning and cannot keep a node that does not adopt its
certificate from being signalled more than once a minute.

Upgrade the operator before you move a cluster to a server image that reads
its credentials only on `SIGHUP`. An earlier operator never signals a node, so
such a node would keep presenting its previous certificate until its pod
restarts. This operator finishes renewals on both kinds of image.
