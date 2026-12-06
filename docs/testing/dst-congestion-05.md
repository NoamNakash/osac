# ComputeInstance DST congestion oracle and bounds

The simulator stores its own received-intent, job acceptance and resource
effect receipts. Loss of a provider request, operation or cleanup index can
therefore trigger an accounting failure. Finalization while independently
recorded provisioning intent can still commit triggers a lifecycle violation.

Each scheduled event, worker permit, and inline launch receive/queue
transition consumes one of the 2,000 work items. Processing and settlement
already run as scheduled events. Work at exactly one hour of virtual time
or exactly the final event count is allowed. A drained queue with a
suspended worker, unresolved fault, or pending server request fails with
replay context.

Run the focused Ginkgo checks from `osac-operator/`:

```bash
go test -race ./internal/controller -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='ComputeInstance DST (congestion oracle and bounds|ownership checks|budgets)'
```

The tests use the real reconciler and task engine with simulated AAP and
Kubernetes state. Coverage of the shared multi-VM bounds belongs to Task 2.03.
