# VMaaS event ordering demo

Deterministic simulation testing (DST) runs the real ComputeInstance
reconciler and task engine against controlled dependencies. A virtual clock
and an explicit seed make the same event schedule replayable.

Use the Go version declared by the operator module. From the repository root,
run `cd osac-operator`. Go module dependencies must be available. These
commands select standalone tests using simulated Kubernetes and AAP.

## The job finishes before its launch reply arrives

```bash
KUBEBUILDER_ASSETS=/nonexistent go test -v ./internal/controller \
  -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='handles a launch reply delivered after the same job completes' \
  -ginkgo.v -dst-seed=2
```

One VM's provisioning job commits at virtual time 1s and finishes at 4s.
The launch reply arrives at 8s. Until then, OSAC has no job ID and has not
marked the VM Ready. After the reply, it records that job's ID, reaches Ready
and cleans up after deletion. The test checks that only one provisioning job
was launched. The harness runs the seed twice and compares both traces.

For a second ordering example, change the focus to
`delivers the original Get snapshot after provisioning becomes terminal`.
A Get captures `running` before the job finishes, but its response arrives
after completion. A fresh poll observes `successful` and the VM reaches Ready.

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

Before the demo regression was added, the full paired corpus passed 104 specs
in about 18 minutes. See the
[operator replay guide](osac-operator.md) for the full command and model
boundaries.
