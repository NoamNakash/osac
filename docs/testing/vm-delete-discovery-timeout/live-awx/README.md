# Real AWX execution results

Run: `dst-live-20261202T113339Z`, 2026-12-02, 11:33:39–11:37:02 UTC.
Environment: the existing user-selected Kind dev-full cluster. No AAP or cluster was installed or restarted.

## Result

The real AWX pre-commit case reproduced a launch continuing after client timeout and becoming discoverable after more than two minutes.
This supports a necessary condition of the candidate. It is not an end-to-end reproduction of premature OSAC finalizer removal or an orphaned VM.
The response-loss-after-commit case did not reproduce delayed visibility of a committed labeled job.
The label-disabled control separately demonstrated missing labels caused by template configuration.

All three cases used uniquely named copies of the existing Demo Job Template.
They exercised actual AWX launch, database, discovery, execution and cancellation with its Demo playbook, not the OSAC VM playbook.
No ComputeInstance, VM, VMI, DataVolume, Pod or Secret was created by a test playbook.
The tests did not modify the deployed operator, original job templates, existing VM, or global AWX configuration.

## Target and route

- AWX API reports `24.6.1`. Web/task runtime image digest: `sha256:5d47e132014ae4c6a026a2e8f19ce7b3cf3c8f313d59e44fdfa95cd9f3669209`.
- PostgreSQL reports `15.19`. `statement_timeout=0`, `lock_timeout=0`.
- Installed Django configuration: `DATABASES['default']['ATOMIC_REQUESTS'] = True`.
- AWX nginx configuration explicitly sets `uwsgi_read_timeout 120s`.
- Test client: Python standard-library HTTP, configured 30-second request timeout. This matches the audited Go client's timeout duration, but is not the Go client itself.
- Route: localhost-only Kubernetes service port-forward → `awx-service` → AWX nginx/uWSGI → installed launch endpoint → PostgreSQL.
- OSAC normally calls the same service directly. These tests did not traverse Envoy or a Red Hat AAP gateway.
- The OSAC token and separately authenticated admin both map to AWX user ID 1, `admin`, superuser. This environment cannot establish behavior differences between separate privilege levels.
- Test jobs used execution-environment ID 2, configured as `quay.io/ansible/awx-ee:latest`, and Demo project revision `347e44fea036c94d5f60e544de006453ee5c71ad` where recorded.
- The OSAC VM templates use a different project and execution environment. Their settings are recorded in `environment.json`.
- Kubernetes audit logging was not configured. No finalizer or VM-write evidence was collected in these boundary tests.

## Label-disabled control

Test template 50 copied the Demo template, with `ask_labels_on_launch=false`.
The deployment's original OSAC create/delete VM templates, IDs 16 and 17, were also observed with that flag false. They were not changed.

At 11:33:40.360882 UTC, launch returned HTTP 201, job 44, and `ignored_fields.labels=[1]`.
Both principals' label queries returned HTTP 200 with zero jobs. Admin job detail showed an empty label list.
Cancellation returned HTTP 202 at 11:33:41.161744 UTC. Job 44 reached `canceled` with a recorded finish time of 11:33:45.257931 UTC.

This establishes a configuration reason for empty label discovery on this AWX build. It is not evidence of read-visibility lag.
It does not establish that the old deployed OSAC operator uses the same attempt-label recovery path as the audited branch.

## Case A: response dropped after committed job visibility

Test template 51 enabled labels on launch. A localhost-only proxy forwarded the request normally and intercepted its successful response.
Before dropping that response, a separate `awx-manage` process opened its own database connection and queried the job.
The separate database connection saw job 46 as `running`. This establishes committed cross-connection visibility before the response drop.
The exact commit instant was not measured.

| UTC | Observation |
|---|---|
| 11:33:46.841657 | Proxy receives HTTP 201 for job 46, with no ignored fields |
| 11:33:47.757872 | Separate database observer sees job 46, `running` |
| 11:33:48.021574 | Proxy drops the response |
| 11:33:48.021917 | Client observes `RemoteDisconnected` |
| 11:33:48.581638 | Both principals' label queries return job 46 |
| 11:33:52.747956 | Cancellation acknowledged with HTTP 202 |
| 11:33:52.770698 | AWX records terminal finish time, `canceled` |

Three discovery samples found the job under both credentials. This finite run establishes no universal visibility upper bound.

## Case B: client timeout while the Controller transaction is blocked

Test template 52 enabled labels. An independent AWX process opened a transaction and held `select_for_update()` locks on only this dedicated JobTemplate for 180 seconds.
The launch request was sent immediately through the normal AWX endpoint, without proxy queueing.
PostgreSQL independently reported its backend waiting on the lock holder's transaction.
No schema changes, triggers, global settings, or AWX source patches were used.

| UTC | Observation |
|---|---|
| 11:33:54.140440 | Lock-holder database timestamp, backend 234920, transaction 138150 |
| 11:33:54.142711 | Launch sent, client timeout configured to 30 seconds |
| 11:33:55.609007 onward | Separate database queries see launch backend 234922, transaction 138153, waiting on `Lock/transactionid`, blocked by backend 234920 |
| 11:34:27.633316 | Sampler records the completed client's TimeoutError at elapsed 33.492s |
| 11:36:51.997179 | Last empty discovery sample: HTTP 200, zero jobs for both principals, elapsed 177.691s |
| 11:36:54 approximately | The 180-second lock expires; its process subsequently exits 0 |
| 11:36:54.267496 | AWX job 48 records its actual execution start |
| 11:36:57.687891 | AWX job 48 records successful finish |
| 11:36:58.490166 | First sampled discovery of job 48 by both principals, elapsed 184.008s |
| 11:37:00.575322 | Separate database observer sees job 48, `successful` |

The timeout was detected by a periodic sampler. Its recorded time is an upper observation bound, not the precise socket-timeout instant.
The empty-discovery interval extended beyond two minutes after that observation.
Job 48's `created` field is 11:33:54.202636 UTC, before the transaction could finish. That field must not be used as a commit timestamp.
Discovery sampling varied around six seconds because each sample also ran a database observer. Sub-sample timing is unknown.
The exact commit instant was not captured. Cross-transaction row-lock blocking and later independent database visibility bound the relevant behavior.

By the first job-detail poll, job 48 was already successful and `can_cancel=false`.
There is no Case B cancellation acknowledgement to report. Case A supplies acknowledgement-to-terminal observations for its separate job.

## Scope and remaining evidence

These are real AWX execution results, not simulated provider responses.
The pre-commit delay was deliberately induced with a lock on a dedicated test template. It is not a claim about naturally occurring lock durations.
No stale reads of a committed labeled job were observed. The positive Case B result is a late-commit/continued-processing result.

Still missing for the complete OSAC candidate:

- A real OSAC create/delete run correlated to finalizer removal and the last actual VM-resource write.
- Validation of the deployed VM playbook and any tombstone, custom hook or other late-write fence.
- Actual VM job execution-environment digest and matching deployed operator source revision.
- Distinct OSAC/admin authorization comparison, if the target deployment uses different principals.
- Target Red Hat AAP Controller/gateway build evidence. Upstream AWX 24.6.1 does not establish all product guarantees.

No claim of an orphaned VM or a confirmed deployed OSAC deletion bug follows from these runs alone.
The two-minute empty-discovery assumption cannot be justified solely by saying a client timeout cancels the server transaction: Case B disproves that for this tested path.

## Artifacts and test-owned inventory

- `events.jsonl`: 101 structured observations, with UTC times, attempt labels, job IDs, discovery results, database backend IDs, cancellation and terminal states.
- `environment.json`: selected build, image, principal and template metadata, excluding credentials and request parameters.
- `run_boundary_cases.py`: the executed driver, with only output-directory configuration added for portability.
- `inspect_environment.py`: portable credential/access helper. Credentials are fetched into memory and never printed or written by the helper.

The run created only AWX templates 50/51/52, labels 1/2/3, and launch jobs 44/46/48, plus dependencies AWX itself scheduled.
All three launch jobs are terminal. The database-lock process exited normally.
The test templates and labels remain available for inspection. No original template or existing VM was deleted.
Do not delete shared Demo/OSAC projects or inventories when cleaning up these copies.

## Run the lab-specific boundary driver again

This driver targets the observed dev-full layout: Demo template ID 7, organization ID 1, namespace-scoped `awx-token` and `awx-admin-password` Secrets, and localhost port 18052.
Verify that source template 7 is the non-provisioning Demo template before using this driver on another deployment.
It creates uniquely named copies and never changes source template 7. It records owned IDs in its output directory.
It deliberately holds a lock on only its copied test template for three minutes.

In one terminal, forward the selected cluster's AWX service:

```bash
kubectl --kubeconfig /path/to/kubeconfig --context YOUR_CONTEXT \
  -n osac port-forward --address 127.0.0.1 service/awx-service 18052:80
```

In another terminal, from this repository root:

```bash
AWX_BOUNDARY_RUN=1 KUBECONFIG=/path/to/kubeconfig \
AWX_KUBE_CONTEXT=YOUR_CONTEXT AWX_NAMESPACE=osac \
AWX_EVIDENCE_DIR="$PWD/.artifacts/awx-boundary-rerun" \
python3 docs/testing/vm-delete-discovery-timeout/live-awx/run_boundary_cases.py
```

The publication parameterizes local access and output paths. `provenance.json` records both driver hashes and the wrapper-only changes from the actual recorded run.
The live tests used Python's HTTP client and a row lock on a copied Demo template. This command does not run OSAC reconciliation or the VM playbooks.
