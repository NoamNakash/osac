# OSAC-9033 Envoy DNS replay

This standalone diagnostic replays controlled DNS answers against Envoy's
gRPC upstream while an existing Fulfillment server stays available. It lives
outside the automated E2E suite so the injected DNS faults remain local to the
diagnostic process. See [OSAC-9033](https://redhat.atlassian.net/browse/OSAC-9033).

## Run it on an existing dev-full kind cluster

Use Python 3, kubectl, grpcurl and a Linux Envoy binary. The experiment was
originally verified with Envoy 1.33.0 and grpcurl 1.9.3. Set the kubeconfig and
context explicitly. In one terminal, start a loopback port-forward to the
Fulfillment gRPC backend.

```sh
export KUBECONFIG="$HOME/.kube/osac-dev-kind-root.kubeconfig"
kubectl --context kind-osac-dev -n osac port-forward --address 127.0.0.1 \
  deployment/fulfillment-grpc-server 28002:8000
```

In another terminal, run both discovery modes from the repository root. Supply
absolute paths with `--envoy` and `--grpcurl` when the binaries are outside PATH.
If needed, copy the Envoy binary from the local ingress Deployment into a
temporary directory with `kubectl exec deployment/fulfillment-ingress-proxy --
cat /usr/local/bin/envoy`, using the same kubeconfig, context, and namespace.

```sh
python3 tools/osac-9033-replay/replay.py STRICT_DNS
python3 tools/osac-9033-replay/replay.py LOGICAL_DNS
```

Stop the port-forward when done. The replay exits nonzero if an expected
transition fails. Use `--help` for port overrides if any defaults are occupied.
It binds DNS, Envoy ingress and the admin listener to loopback. The temporary
Envoy config uses TLS to the loopback backend without certificate validation.
Use this config only with the local port-forward. The probe requests the
DiskImages descriptor without credentials, so `Unauthenticated` is the
expected response when the real backend is reachable. No Delete RPC is sent.

## What the experiment tests

A fixed sequence starts with no address, publishes an address, and then
interleaves a healthy answer with each fault. Each phase waits for the test
resolver to observe multiple queries and reports Envoy membership, DNS
counters, and the reflection outcome as JSON.

| DNS answer | Warm STRICT_DNS | Warm LOGICAL_DNS |
| --- | --- | --- |
| Empty answer with NOERROR | Membership falls to zero and reflection returns no healthy upstream | Keeps the previously resolved address and reaches Fulfillment |
| NXDOMAIN | Membership falls to zero and reflection returns no healthy upstream | Keeps the previously resolved address and reaches Fulfillment |
| SERVFAIL | Keeps the previously resolved address and reaches Fulfillment | Keeps the previously resolved address and reaches Fulfillment |
| Valid address restored | Regains membership and reaches Fulfillment | Reaches Fulfillment |

Either mode can start without a usable upstream if it has never resolved an
address. Watch membership directly. In the STRICT_DNS replay, update_success
increased and update_empty stayed at zero even when membership fell to zero.

## How this narrows the root cause

The Dec 13 VMaaS Full Install job had 137 passing tests, five skips, and one
session teardown error. DiskImage and InstanceType cleanup both failed in
grpcurl's service descriptor lookup with Unavailable and no healthy upstream.
Reflection precedes method dispatch, so the error does not depend on what
either Delete handler would have done.

Envoy had logged UH on reflection requests to both API routes and on
in-cluster controller requests about 2½ minutes earlier. The controller path
bypasses the external OpenShift router, so the earlier burst establishes an
upstream failure at Fulfillment's own Envoy. The captured Envoy log ends before
the teardown failures and router access logging was disabled. Attribution of
those two particular responses remains uncertain.

The gRPC pod was serving other requests near teardown, showed zero restarts,
and the EndpointSlice snapshot reported an earlier last-change trigger. These
observations weigh against a crash or sustained readiness loss. They do not
capture second-by-second readiness or Envoy's actual DNS answers. The gRPC
cluster used STRICT_DNS against a headless Service with no configured active
health checks or outlier ejection. That makes DNS membership changes a
plausible reason for an otherwise live backend to disappear from Envoy.

The replay isolates that hypothesis. Only the DNS reply changes, the same real
backend remains reachable, and the reflection symptom follows membership.
This shows an empty or negative answer is sufficient. It does not establish
that CoreDNS returned either answer in CI, why it would have done so, or which
commit introduced the incident. The decisive evidence would be Envoy's actual
resolver results and membership alongside a timestamped EndpointSlice and
pod readiness watch through CI teardown.

A dedicated ClusterIP Service with LOGICAL_DNS is a mitigation to test. The
Service IP stays stable through pod endpoint changes, and the replay shows
LOGICAL_DNS retains that last resolved address during the injected faults.
This branch exercises discovery only. A deployment-level check should also
verify initial name resolution, backend rollouts and recovery when the
Service itself is recreated. The merged [descriptor retry](https://github.com/osac-project/osac/pull/1747)
covers a short reflection failure while a usable address returns.

[Failed CI job](https://github.com/osac-project/osac/actions/runs/49126855590/job/151120630595)
· [Restricted CI diagnostics](https://github.com/osac-project/osac-ci-artifacts/actions/runs/49134952933)
