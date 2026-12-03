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
	"flag"
	"fmt"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"

	"github.com/osac-project/osac/osac-operator/api/v1alpha1"
	"github.com/osac-project/osac/osac-operator/internal/networktask"
	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

var dstDiagnoseLateCommit = flag.Bool("dst-osac-8557", false, "register the expected-failing queued-launch diagnostic")

var dstDiagnoseCleanupRace = flag.Bool("dst-cleanup-boundary-race", false, "register the expected-failing cleanup observation race diagnostic")

type dstDiscoveryProfile struct {
	offset            time.Duration
	order             int
	cleanupReplyAfter time.Duration
	checkStall        bool
}

func dstStartStagedLaunch(s *dstSimulation, plan dstLaunchPlan) (*dstTransport, *dstCall) {
	GinkgoHelper()
	t := newDSTTransport(s)
	t.launchPlan = &plan
	s.transport = t
	s.startController()
	DeferCleanup(func() { Expect(t.retire()).To(Succeed()) })
	s.reconcile()
	Expect(t.calls).To(HaveLen(1))
	call := t.calls[1]
	Expect(call.launch).NotTo(BeNil())
	Expect(call.launch.owner).To(Equal(s.owner))
	Expect(call.launch.epoch).To(Equal(s.controllerEpoch))
	Expect(call.launch.attempt).To(BeNumerically(">", 0))
	Expect(call.launch.label).NotTo(BeEmpty())
	return t, call
}

func dstExpectCommittedLaunch(s *dstSimulation, call *dstCall, reply dstLaunchReply) {
	GinkgoHelper()
	request := call.launch
	Expect(request.stage).To(Equal(dstLaunchCommitted))
	Expect(request.reply).To(Equal(reply))
	Expect(request.jobID).NotTo(BeZero())
	Expect(request.snapshot.response).NotTo(BeNil())
	Expect(request.snapshot.response.JobID).To(Equal(request.jobID))
	Expect(s.aap.stagedJobs[request.jobID]).To(BeIdenticalTo(request))
	Expect(s.aap.operations[request.jobID].owner).To(Equal(s.owner))
	Expect(request.canExecute(request.jobID)).To(Succeed())
	Expect(request.stages[dstLaunchReceived]).To(Equal(request.issued))
	Expect(request.stages[dstLaunchQueued]).To(Equal(request.issued))
	Expect(request.snapshotAt).To(Equal(request.stages[dstLaunchCommitted]))
	accepted := 0
	for _, receipt := range s.evidence.accepted {
		if receipt.creates {
			Expect(receipt.id).To(Equal(request.jobID))
			accepted++
		}
	}
	Expect(accepted).To(Equal(1))
}

func dstRunDiscoveryBoundary(s *dstSimulation, profile dstDiscoveryProfile) {
	GinkgoHelper()
	t, call := dstStartStagedLaunch(s, dstLaunchPlan{held: true, commitOrder: profile.order})
	t.responseDelay = profile.cleanupReplyAfter
	request := call.launch
	originalEpoch := s.controllerEpoch
	var origin time.Time
	atBoundary := -1
	s.aap.discover = func(label string, jobs []aap.Job, err error) {
		if label != request.label || err != nil || s.controllerEpoch == originalEpoch {
			return
		}
		if origin.IsZero() && len(jobs) == 0 {
			// This successful empty lookup initializes the replacement
			// engine's emptySince in cancelEntryForDelete.
			origin = s.clock.Now()
			s.record("discovery origin epoch=%d call=%d now=%s", s.controllerEpoch, call.id, origin.Sub(s.start))
			request.release(t, networktask.LostLaunchTimeout+profile.offset)
			s.record("planned commit call=%d discovery-age=%s order=%d cleanup-reply-after=%s",
				call.id, networktask.LostLaunchTimeout+profile.offset, profile.order, profile.cleanupReplyAfter)
			if profile.checkStall {
				s.schedule(networktask.LostLaunchTimeout+12*time.Second, "check cleanup progress after tied observation", func() {
					dstObserveCleanupStall(s, call)
				})
			}
		}
		if !origin.IsZero() && s.clock.Now().Equal(origin.Add(networktask.LostLaunchTimeout)) {
			atBoundary = len(jobs)
		}
	}
	s.schedule(t.deadline+time.Millisecond, "restart and request deletion", func() {
		Expect(call.clientDone).To(BeTrue())
		Expect(call.clientErr).To(MatchError(context.DeadlineExceeded))
		Expect(call.clientAt).To(Equal(request.deadline))
		Expect(request.stage).To(Equal(dstLaunchQueued))
		Expect(request.jobID).To(BeZero())
		Expect(s.evidence.accepted).To(BeEmpty())
		s.startController()
		s.delete()
	})
	s.drain(func() {})
	dstExpectCommittedLaunch(s, call, dstReplyDropped)
	Expect(origin).To(Equal(request.deadline.Add(time.Millisecond)))
	Expect(request.stages[dstLaunchCommitted]).To(Equal(origin.Add(networktask.LostLaunchTimeout + profile.offset)))
	if profile.offset < 0 || (profile.offset == 0 && profile.order < 0) {
		Expect(atBoundary).To(Equal(1))
	} else {
		Expect(atBoundary).To(Equal(0))
	}
	s.expectCleanProvider()
}

func describeDSTLateCommitDiagnostic() {
	Describe("ComputeInstance DST congestion OSAC-8557", Label(computeInstanceDSTLabel), func() {
		It("retains the finalizer while a received launch can still commit", func(ctx SpecContext) {
			replayDSTScenario(ctx, "OSAC-8557-beyond-discovery-boundary", func(s *dstSimulation) {
				dstRunDiscoveryBoundary(s, dstDiscoveryProfile{offset: 15 * time.Second, cleanupReplyAfter: time.Second})
			})
		})
	})
}

func dstObserveCleanupStall(s *dstSimulation, call *dstCall) {
	GinkgoHelper()
	// This check runs after the provision and deprovision effects have
	// settled, while proving that the controller still owns the resources.
	if s.deleted || len(s.resources) == 0 {
		return
	}
	dstExpectCommittedLaunch(s, call, dstReplyDropped)
	Expect(s.aap.canStillCreate()).To(BeFalse())
	instance := s.instance()
	Expect(controllerutil.ContainsFinalizer(instance, osacComputeInstanceFinalizer)).To(BeTrue())
	cleanup := dstJob(instance, computeInstanceDeprovisionTask)
	Expect(cleanup).NotTo(BeNil())
	Expect(cleanup.State).To(Equal(v1alpha1.NetworkJobStateSucceeded))
	s.record("lifecycle diagnostic: cleanup completed before late provision effects; finalizer retained with %d owned resources", len(s.resources))
}

func describeDSTCleanupBoundaryDiagnostic() {
	Describe("ComputeInstance DST congestion cleanup boundary diagnostic", Label(computeInstanceDSTLabel), func() {
		It("converges when provision effects win the first post-cleanup poll tie", func(ctx SpecContext) {
			replayDSTScenario(ctx, "discovery-tie-cleanup-stall", func(s *dstSimulation) {
				dstRunDiscoveryBoundary(s, dstDiscoveryProfile{order: 1, cleanupReplyAfter: time.Second, checkStall: true})
			})
		})
	})
}

var _ = Describe("ComputeInstance DST congestion launch stages", Label(computeInstanceDSTLabel), func() {
	for _, scenario := range []struct {
		name      string
		offset    time.Duration
		order     int
		delivered bool
	}{
		{"before deadline", -time.Millisecond, 0, true},
		{"at deadline response first", 0, -1, true},
		{"at deadline timeout first", 0, 1, false},
		{"after deadline", time.Millisecond, 0, false},
	} {
		It("settles the client once "+scenario.name, func(ctx SpecContext) {
			replayDSTScenario(ctx, "client-"+scenario.name, func(s *dstSimulation) {
				deadline := 30 * time.Second
				_, call := dstStartStagedLaunch(s, dstLaunchPlan{
					processAfter: time.Second, settleAfter: time.Second,
					replyAfter: deadline - 2*time.Second + scenario.offset, replyOrder: scenario.order,
				})
				s.drain(func() {})
				Expect(call.launch.stages[dstLaunchProcessing]).To(Equal(call.launch.issued.Add(time.Second)))
				Expect(call.launch.stages[dstLaunchCommitted]).To(Equal(call.launch.issued.Add(2 * time.Second)))
				Expect(call.launch.replyAt).To(Equal(call.launch.deadline.Add(scenario.offset)))
				if scenario.delivered {
					dstExpectCommittedLaunch(s, call, dstReplyDelivered)
					Expect(call.clientErr).NotTo(HaveOccurred())
					Expect(call.clientAt).To(Equal(call.launch.replyAt))
				} else {
					dstExpectCommittedLaunch(s, call, dstReplyDropped)
					Expect(call.clientErr).To(MatchError(context.DeadlineExceeded))
					Expect(call.clientAt).To(Equal(call.launch.deadline))
				}
				Expect(call.clientDone).To(BeTrue())
				Expect(s.ready).To(BeTrue())
			})
		})
	}

	for _, scenario := range []struct {
		name   string
		offset time.Duration
		order  int
	}{
		{"before discovery boundary", -time.Millisecond, 0},
		{"at discovery boundary commit first", 0, -1},
		{"at discovery boundary lookup first", 0, 1},
		{"after discovery boundary", time.Millisecond, 0},
	} {
		It("recovers with immediate cleanup reply when a received launch commits "+scenario.name, func(ctx SpecContext) {
			replayDSTScenario(ctx, "immediate-cleanup-reply-commit-"+scenario.name, func(s *dstSimulation) {
				dstRunDiscoveryBoundary(s, dstDiscoveryProfile{offset: scenario.offset, order: scenario.order, cleanupReplyAfter: 0})
			})
		})
	}

	It("commits an already-processing launch after the client deadline", func(ctx SpecContext) {
		replayDSTScenario(ctx, "processing-launch-commits-after-deadline", func(s *dstSimulation) {
			t, call := dstStartStagedLaunch(s, dstLaunchPlan{processAfter: time.Second, settleAfter: 31 * time.Second})
			request := call.launch
			s.schedule(t.deadline+time.Millisecond, "restart while launch transaction is processing", func() {
				Expect(call.clientAt).To(Equal(request.deadline))
				Expect(call.clientErr).To(MatchError(context.DeadlineExceeded))
				Expect(request.stage).To(Equal(dstLaunchProcessing))
				Expect(request.jobID).To(BeZero())
				Expect(s.evidence.accepted).To(BeEmpty())
				s.startController()
				s.delete()
			})
			s.drain(func() {})
			dstExpectCommittedLaunch(s, call, dstReplyDropped)
			Expect(request.stages[dstLaunchProcessing]).To(Equal(request.issued.Add(time.Second)))
			Expect(request.stages[dstLaunchCommitted]).To(Equal(request.issued.Add(32 * time.Second)))
			Expect(request.stages[dstLaunchCommitted].After(call.clientAt)).To(BeTrue())
			s.expectCleanProvider()
		})
	})

	It("recovers a promptly visible job after its committed response is lost", func(ctx SpecContext) {
		replayDSTScenario(ctx, "post-commit-response-loss", func(s *dstSimulation) {
			t, call := dstStartStagedLaunch(s, dstLaunchPlan{processAfter: time.Second, loseReply: true})
			firstLookup := true
			visible := false
			s.aap.discover = func(label string, jobs []aap.Job, err error) {
				if label == call.launch.label && firstLookup {
					firstLookup = false
					visible = err == nil && len(jobs) == 1 && jobs[0].ID == call.launch.jobID
				}
			}
			s.schedule(t.deadline+time.Millisecond, "delete after lost response", s.delete)
			s.drain(func() {})
			dstExpectCommittedLaunch(s, call, dstReplyLost)
			Expect(call.launch.replyAt.Before(call.clientAt)).To(BeTrue())
			Expect(call.clientErr).To(MatchError(context.DeadlineExceeded))
			Expect(visible).To(BeTrue())
			s.expectCleanProvider()
		})
	})

	for _, scenario := range []struct {
		name  string
		plan  dstLaunchPlan
		stage dstLaunchStage
	}{
		{"authoritative rollback", dstLaunchPlan{processAfter: time.Second, settleAfter: 30 * time.Second, rollback: true}, dstLaunchRolledBack},
		{"never submitted", dstLaunchPlan{unsubmitted: true}, dstLaunchUnsubmitted},
	} {
		It("cleans up after "+scenario.name, func(ctx SpecContext) {
			replayDSTScenario(ctx, scenario.name, func(s *dstSimulation) {
				t, call := dstStartStagedLaunch(s, scenario.plan)
				s.schedule(t.deadline+time.Millisecond, "delete after deadline", func() {
					Expect(call.clientErr).To(MatchError(context.DeadlineExceeded))
					Expect(call.launch.jobID).To(BeZero())
					if scenario.stage == dstLaunchRolledBack {
						Expect(call.launch.stage).To(Equal(dstLaunchProcessing))
					}
					s.delete()
				})
				s.drain(func() {})
				Expect(call.launch.stage).To(Equal(scenario.stage))
				if scenario.stage == dstLaunchRolledBack {
					Expect(call.launch.reply).To(Equal(dstReplyDropped))
					Expect(call.launch.snapshot.err).To(MatchError("modeled authoritative launch rollback"))
					Expect(call.launch.stages[dstLaunchRolledBack].After(call.clientAt)).To(BeTrue())
				} else {
					Expect(call.launch.stages).To(HaveLen(1))
					Expect(call.launch.reply).To(BeEmpty())
				}
				Expect(s.aap.stagedJobs).To(BeEmpty())
				Expect(s.aap.launchRequests).To(HaveLen(1))
				for _, receipt := range s.evidence.accepted {
					Expect(receipt.creates).To(BeFalse(), "the reconciler may launch idempotent deprovision")
				}
				Expect(s.evidence.created).To(BeEmpty())
				s.expectCleanProvider()
			})
		})
	}

	It("classifies ignored launch labels separately from delay", func(ctx SpecContext) {
		replayDSTScenario(ctx, "ignored-launch-label", func(s *dstSimulation) {
			_, call := dstStartStagedLaunch(s, dstLaunchPlan{ignoreLabel: true})
			s.schedule(time.Second, "inspect ignored label and delete", func() {
				Expect(call.clientDone).To(BeTrue())
				Expect(call.clientErr).NotTo(HaveOccurred())
				jobs, err := s.aap.ListJobsByLabel(s.ctx, call.launch.label)
				Expect(err).NotTo(HaveOccurred())
				Expect(jobs).To(BeEmpty())
				Expect(s.aap.GetJob(s.ctx, fmt.Sprint(call.launch.jobID))).Error().NotTo(HaveOccurred())
				s.delete()
			})
			s.drain(func() {})
			dstExpectCommittedLaunch(s, call, dstReplyDelivered)
			Expect(s.traceText()).To(ContainSubstring("control=ignored-label"))
			s.expectCleanProvider()
		})
	})

	for _, control := range []string{"discovery permission denied", "discovery filter rejected"} {
		It("classifies "+control+" separately from an empty lookup", func(ctx SpecContext) {
			replayDSTScenario(ctx, control, func(s *dstSimulation) {
				t, call := dstStartStagedLaunch(s, dstLaunchPlan{loseReply: true})
				s.aap.discoveryControl = control
				var seenError, seenJob bool
				s.aap.discover = func(label string, jobs []aap.Job, err error) {
					if label == call.launch.label {
						seenError = seenError || errors.Is(err, errControl(control))
						seenJob = seenJob || (err == nil && len(jobs) == 1 && jobs[0].ID == call.launch.jobID)
					}
				}
				s.aap.discoveryError = errControl(control)
				s.schedule(t.deadline+time.Millisecond, "delete after lost response", s.delete)
				s.drain(func() {})
				Expect(seenError).To(BeTrue())
				Expect(seenJob).To(BeTrue())
				Expect(s.traceText()).To(ContainSubstring("control=" + control))
				dstExpectCommittedLaunch(s, call, dstReplyLost)
				s.expectCleanProvider()
			})
		})
	}

	It("rejects impossible server histories and accepts legal neighbors", func(ctx SpecContext) {
		replayDSTScenario(ctx, "launch-stage-causality", func(s *dstSimulation) {
			now := s.clock.Now()
			request := dstLaunchRequest{id: 1, issued: now}
			Expect(request.transition(dstLaunchCommitted, now)).To(MatchError(ContainSubstring("invalid stage")))
			Expect(request.transition(dstLaunchReceived, now)).To(Succeed())
			Expect(request.transition(dstLaunchReceived, now)).To(MatchError(ContainSubstring("invalid stage")))
			Expect(request.transition(dstLaunchQueued, now.Add(-time.Millisecond))).To(MatchError(ContainSubstring("time moved backwards")))
			Expect(request.transition(dstLaunchQueued, now)).To(Succeed())
			Expect(request.canExecute(41)).To(MatchError(ContainSubstring("cannot execute before commit")))
			Expect(request.saveReply(dstCallResult{}, now)).To(MatchError(ContainSubstring("invalid snapshot")))
			Expect(request.transition(dstLaunchProcessing, now)).To(Succeed())
			Expect(request.transition(dstLaunchCommitted, now)).To(Succeed())
			request.jobID = 41
			Expect(request.canExecute(41)).To(Succeed())
			Expect(request.canExecute(42)).To(MatchError(ContainSubstring("mismatched job")))
			Expect(request.transition(dstLaunchCommitted, now)).To(MatchError(ContainSubstring("invalid stage")))
			Expect(request.transition(dstLaunchRolledBack, now)).To(MatchError(ContainSubstring("invalid stage")))
			result := dstCallResult{response: &aap.LaunchJobTemplateResponse{JobID: 41}}
			wrongJob := dstCallResult{response: &aap.LaunchJobTemplateResponse{JobID: 42}}
			Expect(request.saveReply(wrongJob, now)).To(MatchError(ContainSubstring("invalid snapshot")))
			Expect(request.saveReply(result, now)).To(Succeed())
			Expect(request.saveReply(result, now)).To(MatchError(ContainSubstring("invalid snapshot")))
			Expect(request.finishReply(dstReplyDelivered, now)).To(Succeed())
			Expect(request.finishReply(dstReplyLost, now)).To(MatchError(ContainSubstring("invalid reply")))

			rollback := dstLaunchRequest{id: 2, issued: now}
			for _, stage := range []dstLaunchStage{dstLaunchReceived, dstLaunchQueued, dstLaunchProcessing, dstLaunchRolledBack} {
				Expect(rollback.transition(stage, now)).To(Succeed())
			}
			Expect(rollback.transition(dstLaunchCommitted, now)).To(MatchError(ContainSubstring("invalid stage")))
			Expect(rollback.saveReply(result, now)).To(MatchError(ContainSubstring("invalid snapshot")))
			Expect(rollback.saveReply(dstCallResult{err: errors.New("rollback")}, now)).To(Succeed())
			Expect(rollback.finishReply(dstReplyDropped, now)).To(Succeed())
		})
	})
})

type errControl string

func (e errControl) Error() string { return string(e) }
