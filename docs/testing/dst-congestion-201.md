# Multi-VM ComputeInstance DST

The multi-actor specs use one fake Kubernetes store, fake clock, event queue,
networktask engine and AAP provider model. Each actor has its own
ComputeInstance reconciler and namespaced key. The shared transport grants
worker steps deterministically and coalesces a repeated delivery for a busy
key.

The profile creates 2, 4 or 16 ComputeInstances across two tenant namespaces.
The first two actors use the same VM name in distinct workload namespaces.
Provision responses and resource effects finish in different actor orders.
The scenarios check job IDs, tenant/API ID/UID ownership, resource keys,
sentinels, interleaved deletion, worker coalescing and teardown. A negative
case bypasses the simulated provider's owner/UID guard and expects the
independent oracle to identify the changed resource.

Run the focused cases from `osac-operator/`:

```bash
KUBEBUILDER_ASSETS=/nonexistent go test -race ./internal/controller \
  -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='ComputeInstance DST multi-VM actors' -dst-corpus
```

The provider UID fence and response/execution delays are model inputs. These
tests establish simulated ownership and scheduler behavior. They do not prove
deployed Ansible deletion safety, principal authorization, guest isolation or
real AAP capacity. Task 2.02 adds explicit shared request/execution queues.
