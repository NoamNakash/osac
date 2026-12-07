# Multi-VM ComputeInstance DST

The multi-actor specs use one fake Kubernetes store, fake clock, event queue,
networktask engine and AAP provider model. Each actor has its own
ComputeInstance reconciler and namespaced key. The shared transport grants
worker steps deterministically and coalesces a repeated delivery for a busy
key.

The profile creates 2, 4 or 16 ComputeInstances across two tenant namespaces.
The first two actors use the same VM name in distinct workload namespaces.
The first provision request is accepted before the second, while the second
response and its resource effects happen before the first. Assertions compare
each provider job ID, saved response and resource effect with its owner.

A separate case deletes the non-primary actor while its provision response is
held. The coalesced reconcile performs delayed label discovery and submits
deprovision. The test checks the pending owner, transport worker, staged
provider request, accepted operation and actor-specific virtual timing. A
mutation check confirms it fails when coalesced dispatch falls back to the
primary actor's owner. A negative ownership case bypasses the simulated
provider guard and expects the independent oracle to detect the changed
resource.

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
