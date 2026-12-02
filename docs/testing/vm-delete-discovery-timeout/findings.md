# Findings and remaining evidence

## Current conclusion

The real OSAC controller releases its ComputeInstance finalizer under an extended-discovery simulation while an accepted provision operation can still create resources.
This is reproduced behavior under the model, not a confirmed deployed AAP defect or an observed orphaned VM.
The schedule was deliberately constructed by extending discovery and resource-creation delays. It was not a production incident or an independently generated random failure.

The first run stops when deprovision starts at virtual 2m1s. The diagnostic continuation stops when the ComputeInstance disappears at 2m2s.
Provisioning remains modeled as hidden until 3m and capable of creating resources until 3m15s.
The finalizer assertion stops execution before late resource creation occurs.
The saved traces identify their historical production-code revision. The portable runner records the current revision for a fresh execution.

## Source findings

- Launch uncertainty is retained as Running with an empty job ID and recovered by attempt-label discovery.
- Two minutes of successful empty discovery can allow delete to proceed. Discovery errors keep it waiting.
- A later reconcile can rediscover a late job, but finalizer removal ends that opportunity.
- Existing engine tests deliberately allow late-job recovery while the object remains available.
- Shared engine documentation relies on manager tombstones after finalizer removal.
- The inspected default VM workflow has no explicit tombstone check in the resource-create path. Deployed custom hooks, admission rules and provider fences remain unverified.
- The finalizer helper skips its own update when the CR is absent. That alone does not abort the parent workflow.
- The source AAP HTTP timeout is 30 seconds. No supported Controller commit/rollback or visibility upper bound was established.

See [audit.md](audit.md) for the source identifiers, contract qualifications, and affected shared consumers.

## Existing dev-full environment: read-only observations

The user selected reuse of an existing local Kind dev-full environment rather than creation of another cluster.
At initial inspection, no new AAP or cluster was created and no deployment changes, fault injection or destructive cleanup ran. Subsequent test-owned AWX boundary cases are recorded below.

| Item | Observed state | Evidence limit |
|---|---|---|
| Kind node | Ready, Kubernetes v1.32.2 | Readiness does not establish provisioning correctness |
| OSAC/Fulfillment | Relevant deployments ready | Running image digests/source revisions still need capture |
| AWX web/task | Image tag quay.io/ansible/awx:24.6.1 | Upstream AWX, not the target Red Hat AAP Controller build |
| AWX task EE sidecar | Image tag quay.io/ansible/awx-ee:24.6.1 | Not proof of the execution environment selected by the VM job template |
| OSAC operator image | ghcr.io/osac-project/osac-operator:latest | Tag alone does not establish the running source revision |
| KubeVirt/CDI | Deployments ready and custom resources report Deployed | No real candidate replay or guest write observed |
| Kubernetes audit | API-server command lacks audit-policy/audit-log flags | Watches and logs provide weaker evidence without audit setup |
| Host isolation | Existing dev-full owns default ports and singleton TopoLVM storage | Another name alone does not isolate a parallel dev-full cluster |

Local kubeconfig contents, credentials, exact local access paths, and confidential endpoint configuration are intentionally excluded from this public bundle.
Use a deployment-owner-supplied kubeconfig and explicit context/namespace for subsequent access.
Browser reachability and the full principal authorization scope remain unverified. Label configuration, principal identity, and the tested launch/discovery behavior now have recorded AWX boundary evidence.

## What would close the candidate

1. Establish whether the modeled empty discovery can occur for the deployed launch path.
2. Distinguish a response dropped after authoritative commit from client timeout before a delayed commit or rollback.
3. Compare label queries as OSAC and admin, including job detail and label associations.
4. Correlate cancellation, terminal state, outstanding remote tasks, last VM write and finalizer removal.
5. Verify deployed protection against writes after deletion, including any tombstone or fence and its ordering races.
6. For a fix, preserve failing-before/passing-after reproduction and a definitive no-launch case demonstrating deletion still completes.

An AWX reproduction would confirm the outcome for that AWX build and route. It would not establish all target AAP product guarantees.
A successful happy-path run cannot establish a hard bound or disprove the candidate.
The [validation plan](validation-plan.md) is partially exercised at the AWX boundary. Its full VM/finalizer procedure remains unexecuted. The [owner request](deployment-owner-request.md) has not been sent.

## Real AWX boundary tests completed

See [the execution report](live-awx/README.md) and its timestamped JSONL evidence.
The tests used real AWX 24.6.1 and PostgreSQL, with dedicated copies of its Demo template.
No existing template, operator deployment, ComputeInstance or VM was modified.

- Label-disabled control: AWX returned `ignored_fields.labels` and the committed job had no labels. Both principals saw empty successful discovery.
- Post-commit response loss: an independent database observer saw the job before its response was dropped. Both principals found it promptly.
- Pre-commit timeout: a transaction lock on the test template kept the launch blocked for 180 seconds. The client timed out, but the same launch later committed and ran successfully.
- OSAC and admin credentials map to the same AWX superuser in this cluster, so no distinct-RBAC comparison is established.
- The test did not exercise OSAC finalizer removal, stock VM provisioning, last VM writes or deployed tombstone protection.

The late-commit precondition is now demonstrated on this real AWX path. The complete OSAC candidate remains open.
