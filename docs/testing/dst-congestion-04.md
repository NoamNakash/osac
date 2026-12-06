# AAP HTTP congestion contracts

From `osac-operator/`, run the Ginkgo client contract specs with Go:

```bash
go test -race ./pkg/aap -count=1 -ginkgo.focus='AAP HTTP congestion contracts'
```

The real Go AAP client calls a controlled local HTTP server. The specs cover a
stalled response body, a disconnected launch, launch label IDs and the job
list label filter, 429 and 503 responses, and cancellation acknowledgement
while a separate job observation still reports running.

The ignored-label fixture returns a job ID and reports the ignored labels.
The client decodes the job ID, and a separate successful filtered lookup
returns no jobs. These are distinct observations of the test endpoint.

Only the test client uses a one-second timeout. These tests run on wall time
and are outside deterministic trace comparison. The server provides fixture
responses without an AAP deployment or database, so the tests establish
client behavior only. AAP commit, rollback, read visibility, provider capacity,
and the end of remote side effects remain outside this evidence.
