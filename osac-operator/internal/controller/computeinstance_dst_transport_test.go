/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"

	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

const dstWorkerWatchdog = 5 * time.Second

type dstWorkerKey struct{}

type dstWorkerReport struct {
	checkpoint dstCheckpoint
	call       *dstCall
	finish     func()
	err        error
}

type dstWorker struct {
	key     string
	owner   dstOwner
	epoch   int
	cancel  context.CancelFunc
	permit  chan dstCallResult
	report  chan dstWorkerReport
	done    chan struct{}
	pending *dstPendingDelivery
}

type dstPendingDelivery struct {
	owner dstOwner
	run   func(context.Context) func()
}

type dstCallResult struct {
	response *aap.LaunchJobTemplateResponse
	job      *aap.Job
	jobs     []aap.Job
	err      error
}

type dstEndpoint string

const (
	dstLaunchEndpoint dstEndpoint = "launch"
	dstGet            dstEndpoint = "get"
	dstList           dstEndpoint = "list"
	dstCancel         dstEndpoint = "cancel"
)

type dstEndpointPlan struct {
	processAfter time.Duration
	replyAfter   time.Duration
	err          error
}

type dstCall struct {
	id          int
	worker      *dstWorker
	server      func() dstCallResult
	clientDone  bool
	clientAt    time.Time
	clientErr   error
	launch      *dstLaunchRequest
	endpoint    dstEndpoint
	target      string
	processedAt time.Time
	snapshot    dstCallResult
}

// Only the scheduler grants permits. It waits for a report from that worker
// before touching simulator state or granting another permit. An issued call
// parks the worker until the scheduler explicitly completes or cancels it.
type dstTransport struct {
	sim              *dstSimulation
	workers          map[string]*dstWorker
	calls            map[int]*dstCall
	nextID           int
	deadline         time.Duration
	responseDelay    time.Duration
	crashAt          dstCheckpoint
	launchPlan       *dstLaunchPlan
	endpoints        map[dstEndpoint]dstEndpointPlan
	responseDelays   map[dstOwner]time.Duration
	launchPlans      map[dstOwner]dstLaunchPlan
	deprovisionPlans map[dstOwner]dstLaunchPlan
}

func newDSTTransport(s *dstSimulation) *dstTransport {
	return &dstTransport{
		sim: s, workers: make(map[string]*dstWorker), calls: make(map[int]*dstCall),
		deadline: 30 * time.Second, responseDelay: time.Second,
	}
}

func (t *dstTransport) deliver(key string, run func(context.Context) func()) error {
	return t.deliverActor(key, t.sim.owner, run)
}

func (t *dstTransport) deliverActor(key string, owner dstOwner, run func(context.Context) func()) error {
	if worker := t.workers[key]; worker != nil {
		worker.pending = &dstPendingDelivery{owner: owner, run: run}
		t.sim.record("worker key=%s epoch=%d coalesced", key, worker.epoch)
		return nil
	}
	t.sim.consumeOwned(owner, "worker start "+key)
	ctx, cancel := context.WithCancel(t.sim.ctx)
	worker := &dstWorker{
		key: key, owner: owner, epoch: t.sim.controllerEpoch, cancel: cancel,
		permit: make(chan dstCallResult, 1), report: make(chan dstWorkerReport, 1), done: make(chan struct{}),
	}
	t.workers[key] = worker
	t.sim.record("worker key=%s epoch=%d started", key, worker.epoch)
	go worker.run(context.WithValue(ctx, dstWorkerKey{}, worker), run)
	return t.step(worker, dstCallResult{})
}

func (w *dstWorker) run(ctx context.Context, run func(context.Context) func()) {
	defer close(w.done)
	var report dstWorkerReport
	returned := false
	defer func() {
		failure := recover()
		switch {
		case failure == dstWorkerCanceled:
			report.err = fmt.Errorf("worker key=%s epoch=%d canceled", w.key, w.epoch)
		case failure != nil || !returned:
			report.err = fmt.Errorf("worker key=%s epoch=%d failed: %v\n%s", w.key, w.epoch, failure, debug.Stack())
		}
		w.report <- report
	}()
	w.wait(ctx)
	report.finish = run(ctx)
	returned = true
}

type dstWorkerStop struct{}

var dstWorkerCanceled = &dstWorkerStop{}

func (w *dstWorker) wait(ctx context.Context) dstCallResult {
	select {
	case <-ctx.Done():
		panic(dstWorkerCanceled)
	case result := <-w.permit:
		if ctx.Err() != nil {
			panic(dstWorkerCanceled)
		}
		return result
	}
}

func (t *dstTransport) step(w *dstWorker, result dstCallResult) error {
	w.permit <- result
	timer := time.NewTimer(dstWorkerWatchdog)
	defer timer.Stop()
	select {
	case report := <-w.report:
		if report.checkpoint != "" {
			t.crashAt = ""
			t.sim.record("worker key=%s epoch=%d yielded at checkpoint=%s", w.key, w.epoch, report.checkpoint)
			t.sim.restartController()
			return nil
		}
		if report.call != nil {
			t.issue(report.call)
			return nil
		}
		if err := t.join(w); err != nil {
			return err
		}
		if report.err != nil {
			return report.err
		}
		t.sim.record("worker key=%s epoch=%d completed", w.key, w.epoch)
		if report.finish != nil {
			report.finish()
		}
		if pending := w.pending; pending != nil {
			w.pending = nil
			t.sim.scheduleOwned(pending.owner, 0, 0, "coalesced reconcile "+w.key, func() {
				if w.epoch == t.sim.controllerEpoch {
					if err := t.deliverActor(w.key, pending.owner, pending.run); err != nil {
						t.sim.fail("%v", err)
					}
				}
			})
		}
		return nil
	case <-timer.C:
		return fmt.Errorf("worker watchdog expired key=%s epoch=%d", w.key, w.epoch)
	}
}

func (t *dstTransport) issue(call *dstCall) {
	t.nextID++
	call.id = t.nextID
	t.calls[call.id] = call
	t.sim.record("call=%d key=%s epoch=%d issued and suspended", call.id, call.worker.key, call.worker.epoch)
	if call.launch != nil {
		call.launch.issue(t, call)
	} else if call.endpoint != "" {
		t.issueEndpoint(call)
	} else {
		delay := t.responseDelay
		if ownerDelay, ok := t.responseDelays[call.worker.owner]; ok {
			delay = ownerDelay
		}
		t.sim.scheduleOwned(call.worker.owner, delay, 0, fmt.Sprintf("response call=%d", call.id), func() {
			if err := t.respond(call.id); err != nil {
				t.sim.fail("%v", err)
			}
		})
	}
	t.sim.scheduleOwned(call.worker.owner, t.deadline, 0, fmt.Sprintf("deadline call=%d", call.id), func() {
		if !call.clientDone && call.worker.epoch == t.sim.controllerEpoch {
			if err := t.complete(call.id, dstCallResult{err: context.DeadlineExceeded}); err != nil {
				t.sim.fail("%v", err)
			}
		}
	})
}

// Processing snapshots provider state independently of the caller's deadline
// and epoch. Only response delivery can resume the suspended worker.
func (t *dstTransport) issueEndpoint(call *dstCall) {
	plan := t.endpoints[call.endpoint]
	s := t.sim
	s.record("call=%d endpoint=%s target=%s queued", call.id, call.endpoint, call.target)
	s.scheduleOwned(call.worker.owner, plan.processAfter, 0, fmt.Sprintf("process %s call=%d", call.endpoint, call.id), func() {
		call.processedAt = s.clock.Now()
		if err := t.endpoints[call.endpoint].err; err != nil {
			call.snapshot.err = err
		} else {
			call.snapshot = call.server()
		}
		if job := call.snapshot.job; job != nil {
			s.record("call=%d get snapshot job=%d status=%s", call.id, job.ID, job.Status)
		}
		for _, job := range call.snapshot.jobs {
			s.record("call=%d list snapshot job=%d status=%s", call.id, job.ID, job.Status)
		}
		s.record("call=%d endpoint=%s processed results=%d error=%v", call.id, call.endpoint, len(call.snapshot.jobs), call.snapshot.err)
		s.scheduleOwned(call.worker.owner, plan.replyAfter, 0, fmt.Sprintf("deliver %s call=%d", call.endpoint, call.id), func() {
			// The pending server callback marks the unreleased response
			// until delivery, even after provider work has completed.
			call.server = nil
			if err := t.deliverResponse(call, call.snapshot); err != nil {
				s.fail("%v", err)
			}
		})
	})
}

func (t *dstTransport) respond(id int) error {
	call := t.calls[id]
	if call == nil {
		return fmt.Errorf("response before request call=%d", id)
	}
	if call.server == nil {
		return fmt.Errorf("duplicate server response call=%d", id)
	}
	result := call.server()
	call.server = nil
	return t.deliverResponse(call, result)
}

func (t *dstTransport) deliverResponse(call *dstCall, result dstCallResult) error {
	if call.clientDone || call.worker.epoch != t.sim.controllerEpoch {
		t.sim.record("call=%d late response dropped", call.id)
		return nil
	}
	return t.complete(call.id, result)
}

func (t *dstTransport) complete(id int, result dstCallResult) error {
	call := t.calls[id]
	if call == nil {
		return fmt.Errorf("client completion before request call=%d", id)
	}
	if call.worker.epoch != t.sim.controllerEpoch {
		return fmt.Errorf("resume of retired epoch=%d call=%d", call.worker.epoch, id)
	}
	if call.clientDone {
		return fmt.Errorf("duplicate client completion call=%d", id)
	}
	t.sim.consumeOwned(call.worker.owner, "worker resume "+call.worker.key)
	call.clientDone = true
	call.clientAt = t.sim.clock.Now()
	call.clientErr = result.err
	t.sim.record("call=%d epoch=%d resumed error=%v", id, call.worker.epoch, result.err)
	return t.step(call.worker, result)
}

func (t *dstTransport) join(w *dstWorker) error {
	w.cancel()
	timer := time.NewTimer(dstWorkerWatchdog)
	defer timer.Stop()
	select {
	case <-w.done:
		delete(t.workers, w.key)
		return nil
	case <-timer.C:
		return fmt.Errorf("worker join watchdog expired key=%s epoch=%d", w.key, w.epoch)
	}
}

func (t *dstTransport) retire() error {
	keys := slices.Sorted(maps.Keys(t.workers))
	for _, key := range keys {
		t.workers[key].cancel()
	}
	var joinErrors []error
	for _, key := range keys {
		w := t.workers[key]
		if err := t.join(w); err != nil {
			joinErrors = append(joinErrors, err)
			continue
		}
		t.sim.record("worker key=%s epoch=%d canceled and joined", key, w.epoch)
	}
	return errors.Join(joinErrors...)
}

func (t *dstTransport) checkDrained() error {
	if len(t.workers) != 0 {
		return fmt.Errorf("event queue drained with active workers: %v", slices.Sorted(maps.Keys(t.workers)))
	}
	for _, id := range slices.Sorted(maps.Keys(t.calls)) {
		call := t.calls[id]
		if call.server != nil || (call.launch != nil && !call.launch.finished()) {
			return fmt.Errorf("event queue drained with pending server work call=%d", id)
		}
	}
	return nil
}

type dstControlledAAP struct {
	*dstAAP
	transport *dstTransport
}

func (a *dstControlledAAP) LaunchJobTemplate(ctx context.Context, req aap.LaunchJobTemplateRequest) (*aap.LaunchJobTemplateResponse, error) {
	var plan *dstLaunchPlan
	if worker, ok := ctx.Value(dstWorkerKey{}).(*dstWorker); ok {
		switch req.TemplateName {
		case dstProvision:
			if actorPlan, exists := a.transport.launchPlans[worker.owner]; exists {
				plan = &actorPlan
			}
		case dstDeprovision:
			if actorPlan, exists := a.transport.deprovisionPlans[worker.owner]; exists {
				plan = &actorPlan
			}
		}
	}
	if plan == nil && req.TemplateName == dstProvision {
		plan = a.transport.launchPlan
	}
	if plan != nil {
		result := a.transport.suspend(ctx, &dstCall{launch: &dstLaunchRequest{
			request: req, plan: *plan,
		}})
		return result.response, result.err
	}
	result := a.transport.call(ctx, func() dstCallResult {
		response, err := a.dstAAP.LaunchJobTemplate(a.sim.ctx, req)
		return dstCallResult{response: response, err: err}
	})
	return result.response, result.err
}

func (a *dstControlledAAP) GetJob(ctx context.Context, id string) (*aap.Job, error) {
	if _, controlled := a.transport.endpoints[dstGet]; !controlled {
		return a.dstAAP.GetJob(ctx, id)
	}
	result := a.transport.suspend(ctx, &dstCall{endpoint: dstGet, target: id, server: func() dstCallResult {
		job, err := a.dstAAP.GetJob(a.sim.ctx, id)
		return dstCallResult{job: job, err: err}
	}})
	return result.job, result.err
}

func (a *dstControlledAAP) ListJobsByLabel(ctx context.Context, label string) ([]aap.Job, error) {
	if _, controlled := a.transport.endpoints[dstList]; !controlled {
		return a.dstAAP.ListJobsByLabel(ctx, label)
	}
	result := a.transport.suspend(ctx, &dstCall{endpoint: dstList, target: label, server: func() dstCallResult {
		jobs, err := a.dstAAP.ListJobsByLabel(a.sim.ctx, label)
		return dstCallResult{jobs: jobs, err: err}
	}})
	return result.jobs, result.err
}

func (a *dstControlledAAP) CancelJob(ctx context.Context, id string) error {
	if _, controlled := a.transport.endpoints[dstCancel]; !controlled {
		return a.dstAAP.CancelJob(ctx, id)
	}
	result := a.transport.suspend(ctx, &dstCall{endpoint: dstCancel, target: id, server: func() dstCallResult {
		return dstCallResult{err: a.dstAAP.CancelJob(a.sim.ctx, id)}
	}})
	return result.err
}

func (t *dstTransport) checkpoint(ctx context.Context, point dstCheckpoint) {
	if point != t.crashAt {
		return
	}
	w := ctx.Value(dstWorkerKey{}).(*dstWorker)
	w.report <- dstWorkerReport{checkpoint: point}
	// The scheduler retires and joins the parked worker before recreating
	// the controller. The durable write has already committed.
	w.wait(ctx)
}

func (t *dstTransport) call(ctx context.Context, server func() dstCallResult) dstCallResult {
	return t.suspend(ctx, &dstCall{server: server})
}

func (t *dstTransport) suspend(ctx context.Context, call *dstCall) dstCallResult {
	w := ctx.Value(dstWorkerKey{}).(*dstWorker)
	call.worker = w
	w.report <- dstWorkerReport{call: call}
	return w.wait(ctx)
}

var _ = Describe("ComputeInstance DST congestion", Label(computeInstanceDSTLabel), func() {
	It("replays a suspended real provisioning launch and coalesces busy-key deliveries", func(ctx SpecContext) {
		replayDSTScenario(ctx, "controlled-real-launch", func(s *dstSimulation) {
			t := newDSTTransport(s)
			s.transport = t
			s.startController()
			defer func() { Expect(t.retire()).To(Succeed()) }()

			s.reconcile()
			Expect(t.calls).To(HaveLen(1))
			call := t.calls[1]
			worker := call.worker
			Expect(call.clientDone).To(BeFalse())
			Expect(s.evidence.accepted).To(BeEmpty())
			s.reconcile()
			s.reconcile()
			Expect(t.workers).To(HaveLen(1))
			Expect(t.workers[s.key.String()]).To(BeIdenticalTo(worker))
			Expect(worker.pending).NotTo(BeNil())

			s.drain(func() {})
			Expect(s.ready).To(BeTrue())
			Expect(s.evidence.accepted).To(HaveLen(1))
			Expect(strings.Count(s.traceText(), "event=coalesced reconcile "+s.key.String())).To(Equal(1))
			Expect(call.clientDone).To(BeTrue())
			Expect(t.workers).To(BeEmpty())
			Expect(worker.done).To(BeClosed())
			Expect(t.complete(1, dstCallResult{})).To(MatchError(ContainSubstring("duplicate client completion")))
		})
	})

	It("parks at an identified-job checkpoint and restarts on the scheduler", func(ctx SpecContext) {
		replayDSTScenario(ctx, "controlled-durable-restart", func(s *dstSimulation) {
			t := newDSTTransport(s)
			t.crashAt = dstProvisionIdentified
			s.transport = t
			s.startController()
			s.enableDurableCheckpoints()
			defer func() { Expect(t.retire()).To(Succeed()) }()

			initialEpoch := s.controllerEpoch
			initialEngine := s.reconciler.Engine
			s.reconcile()
			Expect(t.calls).To(HaveLen(1))
			oldWorker := t.calls[1].worker
			observedRestart := false
			s.drain(func() {
				if s.controllerEpoch == initialEpoch || observedRestart {
					return
				}
				observedRestart = true
				Expect(oldWorker.done).To(BeClosed())
				Expect(s.reconciler.Engine).NotTo(BeIdenticalTo(initialEngine))
				Expect(s.evidence.accepted).To(HaveLen(1))
				Expect(s.aap.canStillCreate()).To(BeTrue())
				job := dstJob(s.instance(), computeInstanceProvisionTask)
				Expect(job).NotTo(BeNil())
				Expect(job.JobID).NotTo(BeEmpty())
			})
			Expect(observedRestart).To(BeTrue())
			Expect(s.controllerEpoch).To(Equal(initialEpoch + 1))
			Expect(s.evidence.accepted).To(HaveLen(1))
			Expect(s.ready).To(BeTrue())
			Expect(t.workers).To(BeEmpty())
		})
	})

	It("replays tied replies to two workers with exclusive permits", func(ctx SpecContext) {
		replayDSTScenario(ctx, "tied-worker-replies", func(s *dstSimulation) {
			t := newDSTTransport(s)
			s.transport = t
			defer func() { Expect(t.retire()).To(Succeed()) }()
			var history []string
			for _, key := range []string{"first", "second"} {
				Expect(t.deliver(key, func(ctx context.Context) func() {
					history = append(history, key+" issued")
					t.call(ctx, func() dstCallResult { return dstCallResult{} })
					history = append(history, key+" resumed")
					s.record("resumed key=%s", key)
					return nil
				})).To(Succeed())
			}
			Expect(history).To(Equal([]string{"first issued", "second issued"}))
			Expect(t.workers).To(HaveLen(2))
			s.drain(func() {})
			Expect(history[2:]).To(ConsistOf("first resumed", "second resumed"))
			Expect(t.workers).To(BeEmpty())
		})
	})

	It("lets server work survive caller deadline and controller restart", func(ctx SpecContext) {
		replayDSTScenario(ctx, "late-launch-after-restart", func(s *dstSimulation) {
			t := newDSTTransport(s)
			t.deadline = time.Second
			t.responseDelay = 2 * time.Second
			s.transport = t
			s.startController()
			defer func() { Expect(t.retire()).To(Succeed()) }()

			s.reconcile()
			Expect(t.calls).To(HaveLen(1))
			call := t.calls[1]
			s.schedule(1500*time.Millisecond, "restart after deadline", func() {
				Expect(call.clientDone).To(BeTrue())
				Expect(call.server).NotTo(BeNil())
				Expect(call.worker.done).To(BeClosed())
				Expect(s.evidence.accepted).To(BeEmpty())
				s.startController()
				Expect(t.complete(call.id, dstCallResult{})).To(MatchError(ContainSubstring("resume of retired epoch")))
			})
			s.drain(func() {})
			Expect(s.evidence.accepted).To(HaveLen(1))
			Expect(s.ready).To(BeTrue())
			Expect(s.traceText()).To(ContainSubstring("call=1 late response dropped"))
		})
	})

	It("rejects a reply before issue and an undeliverable active call, then joins blocked workers", func(ctx SpecContext) {
		s := newDSTSimulation(ctx, "invalid-worker-history", *dstSeed, dstSourceRevision())
		t := newDSTTransport(s)
		s.transport = t
		defer func() { Expect(t.retire()).To(Succeed()) }()
		Expect(t.respond(1)).To(MatchError(ContainSubstring("response before request")))

		Expect(t.deliver("blocked", func(ctx context.Context) func() {
			t.call(ctx, func() dstCallResult { return dstCallResult{} })
			panic("a canceled worker must not resume")
		})).To(Succeed())
		w := t.workers["blocked"]
		s.events = nil
		Expect(s.runEvents(func() {})).To(MatchError(ContainSubstring("event queue drained with active workers")))
		s.startController()
		Expect(w.done).To(BeClosed())
		Expect(t.workers).To(BeEmpty())
		Expect(t.complete(1, dstCallResult{})).To(MatchError(ContainSubstring("resume of retired epoch")))
		Expect(t.checkDrained()).To(MatchError(ContainSubstring("pending server work call=1")))
		Expect(t.respond(1)).To(Succeed())
		Expect(t.respond(1)).To(MatchError(ContainSubstring("duplicate server response")))
	})

	It("forwards worker panics and assertions to the Ginkgo owner", func(ctx SpecContext) {
		s := newDSTSimulation(ctx, "worker-failure", *dstSeed, dstSourceRevision())
		t := newDSTTransport(s)
		s.transport = t
		defer func() { Expect(t.retire()).To(Succeed()) }()
		Expect(t.deliver("panic", func(context.Context) func() { panic("worker panicked") })).
			To(MatchError(ContainSubstring("worker panicked")))
		Expect(t.deliver("assertion", func(context.Context) func() {
			g := NewGomega(func(message string, _ ...int) { panic(message) })
			g.Expect("observed").To(Equal("expected"))
			return nil
		})).To(MatchError(And(ContainSubstring("observed"), ContainSubstring("expected"))))
		Expect(t.workers).To(BeEmpty())
	})
})
