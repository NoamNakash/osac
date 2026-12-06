# ComputeInstance DST observation recovery

The observation recovery specs cover CONG-04, CONG-05, CONG-06, CONG-08,
and CONG-09. They run the production reconciler and task engine against
the staged AAP and Kubernetes doubles.

- Get and label List save the provider result at processing time and deliver
  that result on the original call. While a call is suspended, delivery for
  the same key coalesces. A subsequent poll uses a fresh snapshot.
- Cancel has distinct request, processing, and acknowledgement events.
  The late-completion schedule writes VM resources before the acknowledgement
  and reports terminal status later. The independent operation receipt remains
  unsettled until the terminal event. The immediate-terminal control suppresses
  the scheduled provision effects.
- Launch processing can stall beyond the client deadline. List can return 429
  or 503 independently of successful empty discovery. Get and Cancel outages
  are scoped to their endpoints. Traces include endpoint request counts and
  the explicit release before cleanup converges.
- Controller restart stops and joins the old workers. Queued requests, committed
  jobs, resource effects, and their receipts survive. Responses addressed to
  the retired epoch are dropped.
- The target cache can show absence while resources exist and presence after
  cleanup. An authoritative read failure and a competing status write exercise
  finalizer and version checks. A held Get response for the original job is
  delivered after its worker is retired, the original instance is deleted, and
  a same-name replacement is ready. The response is dropped without resuming
  the retired worker or changing the replacement or its resources.

Run from `osac-operator/` with Go and the module dependencies available.
Set `KUBEBUILDER_ASSETS` to a missing path for the standalone run:

```bash
KUBEBUILDER_ASSETS=/nonexistent go test -race ./internal/controller -run '^TestControllers$' -count=1 \
  -args -ginkgo.label-filter=computeinstance-dst -ginkgo.fail-on-empty \
  -ginkgo.focus='ComputeInstance DST congestion observation recovery' -dst-seed=2
```

Replace `-dst-seed=2` with `-dst-corpus` for the seed corpus, or set the focus
to `drops the original Get response` to run the held-response regression alone.
Real API
persistence and finalizer semantics are covered separately by the retained
Envtest cases in the [operator suite guide](osac-operator.md). The simulated
outages model endpoint results. AAP HTTP behavior, Controller timing,
Kubernetes watch delivery, and guest effects require separate evidence.
The OSAC-8557 diagnostic remains an opt-in expected failure.
