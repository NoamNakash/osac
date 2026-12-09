# VMaaS event ordering demo

Deterministic simulation testing (DST) runs the real ComputeInstance
reconciler and task engine against controlled dependencies. A virtual clock
and an explicit seed make the same event schedule replayable.

Use the Go version declared by the operator module. From the repository root,
run `cd osac-operator`. Go module dependencies must be available. These
commands select standalone tests using simulated Kubernetes and AAP.

## Reordered work across tenants

```bash
KUBEBUILDER_ASSETS=/nonexistent go test -v ./internal/controller \
  -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='ComputeInstance DST multi-VM actors.*two actors' \
  -ginkgo.v -dst-seed=2
```

Job A is accepted before job B. B's reply and provisioning effects finish
first. The scenario checks that job IDs, replies, and resources remain tied
to their original VM and tenant. The harness runs the seed twice and compares
the traces and outcomes.

## An unresolved launch during deletion

```bash
KUBEBUILDER_ASSETS=/nonexistent go test -v ./internal/controller \
  -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='ComputeInstance DST congestion OSAC-8557' \
  -dst-osac-8557 -dst-seed=1
```

This diagnostic intentionally exits 1. Look for
`cleanup finalizer removed with received provisioning intent`. The trace
shows the finalizer removed while the server still has a queued launch that
could commit. In a separate AWX lab run, a Demo job launch committed after
the client timed out. That lab run observed the late commit mechanism.
The DST replay exercises its modeled interaction with OSAC deletion.

The full paired corpus passed 104 specs in about 18 minutes. See the
[operator replay guide](osac-operator.md) for the full command and model
boundaries.
