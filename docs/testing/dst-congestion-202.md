# ComputeInstance DST shared AAP queues

The shared backlog scenarios run several ComputeInstance actors against one
fake AAP provider, one store, one clock, and one event scheduler. Request
processing and job execution have separate slot limits and FIFO queues. A
launch request remains in the request queue after its client times out or its
controller worker is retired. A committed job enters the execution queue and
is label-discoverable before execution begins.

The burst table uses four and sixteen VMs with one or two request slots and one
or two execution slots. Equal-time actor starts use the seeded scheduler order.
The paired replay compares queue order, queue residence, commit, response,
execution, effects, deletion, and ownership evidence. These profiles check the
simulator's capacity and fairness rules. They do not estimate real AAP
throughput, latency, fairness, or gateway behavior.

The recovery scenarios pause request and execution capacity independently.
They verify that a successful empty label lookup stays distinct from a List
failure, that another tenant's execution can progress during a bounded List
outage, and that finite work converges after capacity returns. One scenario
times out a launch, deletes its VM, restarts the controller, confirms the
received request and owner receipt remain queued, then restores request and
execution capacity. Waiting committed jobs remain label-visible while
execution is paused. Invalid zero or negative capacities and negative service
times return model errors.

Run all shared-backlog cases from `osac-operator/`:

```bash
KUBEBUILDER_ASSETS=/nonexistent go test ./internal/controller \
  -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='shared AAP backlog' -dst-seed=2
```

Replace `-dst-seed=2` with `-dst-corpus` to replay all checked-in seeds.
Use `-race` for shared worker and queue scenarios. The real reconciler and
task engine run in-process. AAP request processing and execution are modeled,
and local Envtest covers the Kubernetes API/etcd boundary. No AAP deployment,
Ansible playbook, guest VM, principal authorization, or provider capacity is
exercised.
