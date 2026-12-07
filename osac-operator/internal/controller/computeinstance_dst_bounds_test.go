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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

var _ = Describe("ComputeInstance DST congestion oracle and bounds", Label(computeInstanceDSTLabel), func() {
	DescribeTable("uses received intent after the provider request is erased",
		func(ctx SpecContext, removeFinalizer bool) {
			replayDSTScenario(ctx, fmt.Sprintf("erased-request-finalizer-removed-%t", removeFinalizer), func(s *dstSimulation) {
				_, call := dstStartStagedLaunch(s, dstLaunchPlan{held: true})
				Expect(call.launch.stage).To(Equal(dstLaunchQueued))
				Expect(s.evidence.accepted).To(BeEmpty())
				Expect(s.checkOwnership(s.instance())).To(Succeed())
				delete(s.aap.launchRequests, call.id)
				if removeFinalizer {
					s.delete()
					terminating := s.instance()
					Expect(controllerutil.RemoveFinalizer(terminating, osacComputeInstanceFinalizer)).To(BeTrue())
					Expect(s.store.Update(s.ctx, terminating)).To(Succeed())
					Expect(s.instance()).To(BeNil())
					s.expectViolation(dstLifecycleViolation, "cleanup finalizer removed with received provisioning intent")
				} else {
					s.expectViolation(dstModelViolation, "received launch missing from provider accounting")
				}
			})
		},
		Entry("reports corrupted accounting while the finalizer remains", false),
		Entry("reports unsafe finalization without any job ID", true),
	)

	It("rejects an unresolved fault even when no events remain", func(ctx SpecContext) {
		replayDSTScenario(ctx, "fault-with-no-release-event", func(s *dstSimulation) {
			release := s.trackFault("held discovery")
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("event queue drained before faults ended")))
			Expect(err.Error()).To(ContainSubstring("pendingFaults=[held discovery]"))
			s.record("expected failure: %v", err)
			s.schedule(0, "release discovery", release)
			Expect(s.runEvents(func() {})).To(Succeed())
		})
	})

	It("diagnoses and joins a suspended worker with no future delivery", func(ctx SpecContext) {
		replayDSTScenario(ctx, "worker-with-no-delivery-event", func(s *dstSimulation) {
			t, call := dstStartStagedLaunch(s, dstLaunchPlan{held: true})
			s.events = nil // Deliberately erase the deadline, leaving the worker parked.
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("event queue drained with active workers")))
			for _, detail := range []string{
				"scenario=worker-with-no-delivery-event", "seed=",
				"stage=queued", "pendingWork=0", "pendingFaults=[]", "clientDone=false",
				fmt.Sprintf("workers=[%s epoch=%d]", s.key, call.worker.epoch),
				"liveResources=[]", "createCapableJobs=[]",
			} {
				Expect(err.Error()).To(ContainSubstring(detail))
			}
			s.record("expected failure: %v", err)
			Expect(t.retire()).To(Succeed())
			Expect(call.worker.done).To(BeClosed())
		})
	})

	It("counts worker resumes and inline launch receipt and queue transitions", func(ctx SpecContext) {
		replayDSTScenario(ctx, "inline-transition-budget", func(s *dstSimulation) {
			t := newDSTTransport(s)
			t.launchPlan = &dstLaunchPlan{held: true}
			s.transport = t
			s.startController()
			defer func() { Expect(t.retire()).To(Succeed()) }()
			s.budget.maxEvents = 3
			s.schedule(0, "initial reconcile", s.reconcile)
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("event limit before launch queued")))
			Expect(s.eventsRun).To(Equal(s.budget.maxEvents))
			Expect(err.Error()).To(ContainSubstring("stage=received"))
			Expect(t.calls[1].launch.stage).To(Equal(dstLaunchReceived))
			Expect(s.evidence.accepted).To(BeEmpty())
			s.record("expected failure: %v", err)
		})
	})

	It("allows the last work item exactly at both budget limits", func(ctx SpecContext) {
		replayDSTScenario(ctx, "inclusive-budget-boundaries", func(s *dstSimulation) {
			s.budget.maxEvents = 1
			s.schedule(time.Hour, "last allowed work", func() {})
			Expect(s.runEvents(func() {})).To(Succeed())
			Expect(s.eventsRun).To(Equal(s.budget.maxEvents))
			Expect(s.clock.Since(s.start)).To(Equal(s.budget.maxVirtualTime))
		})
	})
})

var _ = Describe("ComputeInstance DST shared bounds", Label(computeInstanceDSTLabel), func() {
	It("rejects excess actor work while shared capacity remains", func(ctx SpecContext) {
		replayDSTScenario(ctx, "per-VM-limit-in-shared-world", func(s *dstSimulation) {
			actors := dstMultiActors(s, 2)
			s.budget.maxEvents = 2
			for i := range 3 {
				s.scheduleOwned(actors[1].owner, time.Duration(i)*time.Second, 0, "secondary work", func() {})
			}
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("per-VM event limit")))
			Expect(err.Error()).To(ContainSubstring(actors[1].owner.apiID))
			Expect(s.eventsRun).To(Equal(2))
		})
	})
	It("charges shared work against the world limit", func(ctx SpecContext) {
		replayDSTScenario(ctx, "shared-world-event-limit", func(s *dstSimulation) {
			actors := dstMultiActors(s, 2)
			s.budget.maxEvents = 1
			s.scheduleOwned(actors[1].owner, 0, 0, "actor work", func() {})
			s.schedule(time.Second, "shared work", func() {})
			s.schedule(2*time.Second, "excess shared work", func() { Fail("excess work ran") })
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("event limit")))
			Expect(err.Error()).To(ContainSubstring("events=2/2 sharedWork=1"))
			Expect(err.Error()).To(ContainSubstring("excess shared work"))
		})
	})
	It("rejects work past the shared deadline with two actors pending", func(ctx SpecContext) {
		replayDSTScenario(ctx, "shared-world-time-limit", func(s *dstSimulation) {
			actors := dstMultiActors(s, 2)
			for _, actor := range actors {
				s.scheduleOwned(actor.owner, time.Hour+time.Millisecond, 0, actor.key.String(), func() { Fail("late work ran") })
			}
			err := s.runEvents(func() {})
			Expect(err).To(MatchError(ContainSubstring("virtual time limit")))
			Expect(err.Error()).To(ContainSubstring("pendingWork=2"))
			for _, actor := range actors {
				Expect(err.Error()).To(ContainSubstring(actor.key.String()))
			}
		})
	})
})
