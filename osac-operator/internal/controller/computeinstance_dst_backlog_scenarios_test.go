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
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"
	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

var _ = Describe("ComputeInstance DST shared AAP backlog", Label(computeInstanceDSTLabel), func() {
	It("rejects invalid initial queue capacities and service durations", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-invalid-profile", func(s *dstSimulation) {
			invalidProfiles := []dstQueueProfile{
				{requestSlots: 0, executionSlots: 1},
				{requestSlots: -1, executionSlots: 1},
				{requestSlots: 1, executionSlots: 0},
				{requestSlots: 1, executionSlots: -1},
				{requestSlots: 1, executionSlots: 1, requestService: -time.Second},
				{requestSlots: 1, executionSlots: 1, executionService: -time.Second},
				{requestSlots: 1, executionSlots: 1, deprovisionService: -time.Second},
			}
			for _, profile := range invalidProfiles {
				err := s.aap.enableBacklog(profile)
				var violation *dstViolation
				Expect(errors.As(err, &violation)).To(BeTrue())
				Expect(violation.kind).To(Equal(dstModelViolation))
			}
			Expect(s.aap.backlog).To(BeNil())
		})
	})

	DescribeTable("bounds request and execution slots while draining a burst",
		func(ctx SpecContext, count, requestSlots, executionSlots int) {
			replayDSTScenario(ctx, fmt.Sprintf("AAP-backlog-vms-%d-request-%d-execution-%d", count, requestSlots, executionSlots), func(s *dstSimulation) {
				transport := newDSTTransport(s)
				s.transport = transport
				s.startController()
				defer func() { Expect(transport.retire()).To(Succeed()) }()
				actors := dstMultiActors(s, count)
				Expect(s.aap.enableBacklog(dstQueueProfile{
					requestSlots: requestSlots, executionSlots: executionSlots,
					requestService: time.Second, executionService: 5 * time.Second,
					deprovisionService: 2 * time.Second,
				})).To(Succeed())
				transport.launchPlans = make(map[dstOwner]dstLaunchPlan, count)
				for i, actor := range actors {
					transport.launchPlans[actor.owner] = dstLaunchPlan{replyAfter: 250 * time.Millisecond}
					s.scheduleOrdered(0, 0, fmt.Sprintf("burst actor %02d %s", i, actor.key), actor.reconcile)
				}

				deleteScheduled := false
				waitingJobsObserved := make(map[int]bool)
				maxActiveRequests, maxActiveExecutions := 0, 0
				s.drain(func() {
					backlog := s.aap.backlog
					Expect(backlog.activeRequests).To(BeNumerically("<=", requestSlots), s.traceText())
					Expect(backlog.activeExecutions).To(BeNumerically("<=", executionSlots), s.traceText())
					maxActiveRequests = max(maxActiveRequests, backlog.activeRequests)
					maxActiveExecutions = max(maxActiveExecutions, backlog.activeExecutions)
					for _, queued := range backlog.executionQueue {
						op := queued.operation
						if waitingJobsObserved[op.launch.id] {
							continue
						}
						jobs, err := s.aap.ListJobsByLabel(s.ctx, op.launch.label)
						Expect(err).NotTo(HaveOccurred())
						visible := slices.ContainsFunc(jobs, func(job aap.Job) bool {
							return job.ID == op.launch.id && job.Status == "pending"
						})
						Expect(visible).To(BeTrue(), s.traceText())
						Expect(op.executionStartedAt.IsZero()).To(BeTrue(), s.traceText())
						waitingJobsObserved[op.launch.id] = true
					}
					if !deleteScheduled && slices.ContainsFunc(actors, func(actor *dstActor) bool { return !actor.ready }) == false {
						deleteScheduled = true
						for _, actor := range actors {
							s.scheduleOrdered(0, 0, "delete burst actor "+actor.key.String(), actor.delete)
						}
					}
				})

				Expect(deleteScheduled).To(BeTrue(), s.traceText())
				Expect(maxActiveRequests).To(Equal(requestSlots), s.traceText())
				Expect(maxActiveExecutions).To(Equal(executionSlots), s.traceText())
				Expect(s.aap.backlog.maxRequestDepth).To(BeNumerically(">", 0), s.traceText())
				Expect(s.aap.backlog.maxExecutionDepth).To(BeNumerically(">", 0), s.traceText())
				Expect(waitingJobsObserved).NotTo(BeEmpty(), s.traceText())
				provisions := dstActorOperations(s, actors, dstProvision)
				Expect(provisions).To(HaveLen(count))
				for _, op := range provisions {
					Expect(op.requestSequence).To(BeNumerically(">", 0))
					Expect(op.executionSequence).To(BeNumerically(">", 0))
					Expect(op.executionStartedAt.IsZero()).To(BeFalse())
					Expect(op.settledAt.IsZero()).To(BeFalse())
				}
				dstExpectQueueOrder(provisions, func(op *dstOperation) int { return op.requestSequence }, func(op *dstOperation) time.Time {
					return op.staged.requestStartedAt
				})
				dstExpectQueueOrder(provisions, func(op *dstOperation) int { return op.executionSequence }, func(op *dstOperation) time.Time {
					return op.executionStartedAt
				})
				Expect(s.aap.backlog.checkDrained()).To(Succeed())
				Expect(transport.workers).To(BeEmpty(), s.traceText())
				s.expectCleanProvider()
			})
		},
		Entry("four VMs through one request and one execution slot", 4, 1, 1),
		Entry("four VMs through two request and two execution slots", 4, 2, 2),
		Entry("sixteen VMs through one request and two execution slots", 16, 1, 2),
		Entry("sixteen VMs through two request and one execution slot", 16, 2, 1),
	)

	It("rejects zero-capacity recovery instead of reporting a drained backlog", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-zero-capacity-recovery", func(s *dstSimulation) {
			transport := newDSTTransport(s)
			s.transport = transport
			actor := s.actors[s.key]
			Expect(s.aap.enableBacklog(dstQueueProfile{
				requestSlots: 1, executionSlots: 1, executionService: time.Second,
			})).To(Succeed())
			backlog := s.aap.backlog
			backlog.pauseRequests()
			backlog.pauseExecutions()
			transport.launchPlans = map[dstOwner]dstLaunchPlan{actor.owner: {}}
			s.startController()
			defer func() { Expect(transport.retire()).To(Succeed()) }()
			actor.reconcile()
			Expect(backlog.requestQueue).To(HaveLen(1))
			queued := backlog.requestQueue[0]
			if err := backlog.recover(0, 1); err == nil {
				Fail("zero request capacity must be rejected")
			} else {
				var violation *dstViolation
				Expect(errors.As(err, &violation)).To(BeTrue())
				Expect(violation.kind).To(Equal(dstModelViolation))
				Expect(violation.message).To(ContainSubstring("requires positive capacity"))
			}
			Expect(backlog.requestQueue).To(ConsistOf(queued))
			Expect(backlog.diagnostics()).To(ContainSubstring(fmt.Sprintf("call=%d", queued.request.id)))
			Expect(backlog.recover(1, 1)).To(Succeed())
			deleteScheduled := false
			s.drain(func() {
				if actor.ready && !actor.deleted && !deleteScheduled {
					deleteScheduled = true
					s.schedule(0, "delete recovered actor", actor.delete)
				}
			})
			Expect(actor.deleted).To(BeTrue(), s.traceText())
			Expect(backlog.checkDrained()).To(Succeed())
			s.expectCleanProvider()
		})
	})

	It("rejects capacity reductions below occupied slots atomically", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-occupied-capacity", func(s *dstSimulation) {
			Expect(s.aap.enableBacklog(dstQueueProfile{requestSlots: 2, executionSlots: 2})).To(Succeed())
			b := s.aap.backlog
			b.activeRequests, b.activeExecutions = 2, 2
			b.pauseRequests()
			b.pauseExecutions()
			for _, err := range []error{b.recoverRequests(1), b.recoverExecutions(1), b.recover(3, 1)} {
				var violation *dstViolation
				Expect(errors.As(err, &violation)).To(BeTrue())
				Expect(violation.kind).To(Equal(dstModelViolation))
				Expect(violation.message).To(ContainSubstring("below active work"))
			}
			Expect(b.profile.requestSlots).To(Equal(2))
			Expect(b.profile.executionSlots).To(Equal(2))
			Expect(b.requestPaused && b.executionPaused).To(BeTrue())
			Expect(b.recover(2, 2)).To(Succeed())
		})
	})

	It("retains the finalizer across delayed Cancel under shared backlog", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-delayed-cancel", func(s *dstSimulation) {
			t := newDSTTransport(s)
			s.transport = t
			actors := dstMultiActors(s, 4)
			victim := actors[0]
			s.aap.lateProvision = true
			Expect(s.aap.enableBacklog(dstQueueProfile{
				requestSlots: 1, executionSlots: 1, requestService: time.Second,
				executionService: time.Second, deprovisionService: time.Second,
			})).To(Succeed())
			t.launchPlans = make(map[dstOwner]dstLaunchPlan)
			for i, actor := range actors {
				t.launchPlans[actor.owner] = dstLaunchPlan{}
				s.scheduleOrdered(0, i, "submit "+actor.key.String(), actor.reconcile)
			}
			t.endpoints = map[dstEndpoint]dstEndpointPlan{
				dstCancel: {replyAfter: 4 * time.Second},
				dstList:   {},
			}
			s.startController()
			defer func() { Expect(t.retire()).To(Succeed()) }()
			s.schedule(1500*time.Millisecond, "delete while both queues are saturated", func() {
				b := s.aap.backlog
				Expect(b.activeRequests).To(Equal(1))
				Expect(b.activeExecutions).To(Equal(1))
				Expect(b.requestQueue).NotTo(BeEmpty())
				victim.delete()
			})
			sawHeld, sawAck, deletePeers := false, false, false
			s.drain(func() {
				calls := dstEndpointCalls(t, dstCancel)
				if !sawAck && len(calls) > 0 {
					call := calls[0]
					if !call.processedAt.IsZero() {
						Expect(call.worker.owner).To(Equal(victim.owner))
						Expect(s.aap.canStillCreateFor(victim.owner)).To(BeTrue(), s.traceText())
						Expect(s.actorInstance(victim.owner).Finalizers).To(ContainElement(osacComputeInstanceFinalizer))
						if call.clientDone {
							Expect(sawHeld).To(BeTrue())
							Expect(call.clientErr).NotTo(HaveOccurred())
							Expect(call.clientAt.Sub(call.processedAt)).To(Equal(4 * time.Second))
							sawAck = true
						} else {
							sawHeld = true
						}
					}
				}
				if !deletePeers && victim.deleted && !slices.ContainsFunc(actors[1:], func(actor *dstActor) bool { return !actor.ready }) {
					deletePeers = true
					for _, actor := range actors[1:] {
						s.schedule(0, "delete peer "+actor.key.String(), actor.delete)
					}
				}
			})
			Expect(sawAck && deletePeers).To(BeTrue(), s.traceText())
			Expect(t.workers).To(BeEmpty())
			Expect(s.aap.backlog.checkDrained()).To(Succeed())
			s.expectCleanProvider()
		})
	})

	It("keeps a received launch queued through timeout, deletion, and restart", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-timeout-delete-restart-recovery", func(s *dstSimulation) {
			transport := newDSTTransport(s)
			s.transport = transport
			actors := dstMultiActors(s, 2)
			Expect(s.aap.enableBacklog(dstQueueProfile{
				requestSlots: 1, executionSlots: 1,
				requestService: time.Second, executionService: 2 * time.Second,
				deprovisionService: time.Second,
			})).To(Succeed())
			backlog := s.aap.backlog
			backlog.pauseRequests()
			backlog.pauseExecutions()
			transport.launchPlans = make(map[dstOwner]dstLaunchPlan, len(actors))
			for _, actor := range actors {
				transport.launchPlans[actor.owner] = dstLaunchPlan{replyAfter: 100 * time.Millisecond}
			}
			s.startController()
			defer func() { Expect(transport.retire()).To(Succeed()) }()

			s.scheduleOrdered(0, 0, "submit primary launch", actors[0].reconcile)
			s.scheduleOrdered(time.Millisecond, 0, "submit secondary launch", actors[1].reconcile)
			var secondaryCall *dstCall
			var recoveredExecutions bool
			s.schedule(3*time.Millisecond, "delete secondary while launch requests are queued", func() {
				for _, entry := range backlog.requestQueue {
					if entry.request.owner == actors[1].owner {
						secondaryCall = transport.calls[entry.request.id]
						break
					}
				}
				Expect(secondaryCall).NotTo(BeNil(), s.traceText())
				Expect(secondaryCall.launch.stage).To(Equal(dstLaunchQueued))
				Expect(secondaryCall.clientDone).To(BeFalse())
				Expect(s.aap.operations).To(BeEmpty())

				jobs, err := s.aap.ListJobsByLabel(s.ctx, secondaryCall.launch.label)
				Expect(err).NotTo(HaveOccurred())
				Expect(jobs).To(BeEmpty(), s.traceText())
				s.record("successful empty discovery while owner=%s request remains queued", actors[1].owner.apiID)
				actors[1].delete()
			})
			s.schedule(31*time.Second, "restart after the secondary client deadline", func() {
				Expect(secondaryCall).NotTo(BeNil(), s.traceText())
				Expect(secondaryCall.clientDone).To(BeTrue(), s.traceText())
				Expect(secondaryCall.clientErr).To(MatchError(context.DeadlineExceeded))
				Expect(secondaryCall.launch.stage).To(Equal(dstLaunchQueued))
				Expect(s.aap.operations).To(BeEmpty(), s.traceText())
				Expect(dstOwnerHasFinalizer(s.actorInstance(actors[1].owner), actors[1].owner)).To(BeTrue(), s.traceText())
				s.startController()
				Expect(secondaryCall.worker.done).To(BeClosed())
				queued := slices.ContainsFunc(backlog.requestQueue, func(entry *dstQueuedLaunch) bool {
					return entry.request == secondaryCall.launch && entry.request.owner == actors[1].owner
				})
				Expect(queued).To(BeTrue(), s.traceText())
				Expect(s.pendingLaunchReceipts()).NotTo(BeEmpty())
				Expect(dstOwnerHasFinalizer(s.actorInstance(actors[1].owner), actors[1].owner)).To(BeTrue())

				jobs, err := s.aap.ListJobsByLabel(s.ctx, secondaryCall.launch.label)
				Expect(err).NotTo(HaveOccurred())
				Expect(jobs).To(BeEmpty(), s.traceText())
				Expect(backlog.recoverRequests(1)).To(Succeed())
				for _, actor := range actors {
					s.schedule(0, "reconcile actor after server restart "+actor.key.String(), actor.reconcile)
				}
			})

			s.drain(func() {
				if recoveredExecutions || len(backlog.requestQueue) != 0 || backlog.activeRequests != 0 {
					return
				}
				provisions := dstActorOperations(s, actors, dstProvision)
				if len(provisions) != len(actors) || len(backlog.executionQueue) < len(actors) {
					return
				}
				for _, operation := range provisions {
					Expect(operation.executionStartedAt.IsZero()).To(BeTrue(), s.traceText())
					jobs, err := s.aap.ListJobsByLabel(s.ctx, operation.launch.label)
					Expect(err).NotTo(HaveOccurred())
					Expect(slices.ContainsFunc(jobs, func(job aap.Job) bool {
						return job.ID == operation.launch.id && job.Status == "pending"
					})).To(BeTrue(), s.traceText())
				}
				s.record("all committed provisioning jobs are label-visible while execution capacity remains paused")
				Expect(backlog.recoverExecutions(1)).To(Succeed())
				recoveredExecutions = true
			})

			Expect(secondaryCall).NotTo(BeNil(), s.traceText())
			Expect(secondaryCall.clientErr).To(MatchError(context.DeadlineExceeded))
			Expect(actors[0].ready).To(BeTrue(), s.traceText())
			Expect(actors[0].resources).To(HaveLen(5), s.traceText())
			Expect(actors[1].deleted).To(BeTrue(), s.traceText())
			Expect(actors[1].resources).To(BeEmpty(), s.traceText())
			Expect(recoveredExecutions).To(BeTrue(), s.traceText())
			Expect(backlog.checkDrained()).To(Succeed())
			Expect(transport.workers).To(BeEmpty(), s.traceText())
			Expect(s.aap.canStillCreateFor(actors[1].owner)).To(BeFalse(), s.traceText())
		})
	})

	It("keeps List errors distinct while another tenant's queued job progresses", func(ctx SpecContext) {
		replayDSTScenario(ctx, "AAP-backlog-list-outage-with-shared-progress", func(s *dstSimulation) {
			transport := newDSTTransport(s)
			s.transport = transport
			actors := dstMultiActors(s, 2)
			s.aap.provisionDelays = map[dstOwner]time.Duration{
				actors[0].owner: 4 * time.Second,
				actors[1].owner: 35 * time.Second,
			}
			Expect(s.aap.enableBacklog(dstQueueProfile{
				requestSlots: 1, executionSlots: 1, requestService: 500 * time.Millisecond,
				executionService: time.Second, deprovisionService: time.Second,
			})).To(Succeed())
			transport.launchPlans = map[dstOwner]dstLaunchPlan{
				actors[0].owner: {replyAfter: 100 * time.Millisecond},
				actors[1].owner: {loseReply: true},
			}
			s.startController()
			defer func() { Expect(transport.retire()).To(Succeed()) }()
			s.scheduleOrdered(0, 0, "submit first tenant launch", actors[0].reconcile)
			s.scheduleOrdered(time.Millisecond, 0, "submit second tenant launch", actors[1].reconcile)
			listOutage := errors.New("simulated AAP List 503 while launch backlog remains active")
			var outageStarted, outageReleased, firstSettled time.Time
			sawListError, outageReleasedFlag := false, false
			s.schedule(time.Second, "start second tenant cleanup during discovery outage", func() {
				transport.endpoints = map[dstEndpoint]dstEndpointPlan{dstList: {err: listOutage}}
				outageStarted = s.clock.Now()
				actors[1].delete()
			})
			s.schedule(31*time.Second+500*time.Millisecond, "restore successful job discovery", func() {
				outageReleased = s.clock.Now()
				delete(transport.endpoints, dstList)
				outageReleasedFlag = true
			})
			s.drain(func() {
				for _, call := range dstEndpointCalls(transport, dstList) {
					if call.snapshot.err != nil {
						Expect(call.snapshot.err).To(MatchError(listOutage))
						Expect(call.snapshot.jobs).To(BeNil())
						sawListError = true
					}
				}
				first := s.aap.operations[dstActorJobIDIfPresent(s, actors[0], dstProvision)]
				if first != nil && !first.settledAt.IsZero() && firstSettled.IsZero() {
					firstSettled = first.settledAt
				}
				if !outageReleasedFlag && !firstSettled.IsZero() {
					Expect(firstSettled.After(outageStarted)).To(BeTrue(), s.traceText())
					Expect(actors[1].ready).To(BeFalse(), s.traceText())
				}
			})

			Expect(sawListError).To(BeTrue(), s.traceText())
			Expect(outageReleasedFlag).To(BeTrue(), s.traceText())
			Expect(firstSettled.After(outageStarted) && firstSettled.Before(outageReleased)).To(BeTrue(), s.traceText())
			Expect(actors[0].ready).To(BeTrue(), s.traceText())
			Expect(actors[0].resources).To(HaveLen(5), s.traceText())
			Expect(actors[1].deleted).To(BeTrue(), s.traceText())
			Expect(actors[1].resources).To(BeEmpty(), s.traceText())
			Expect(s.aap.canStillCreateFor(actors[1].owner)).To(BeFalse(), s.traceText())
			Expect(s.aap.backlog.checkDrained()).To(Succeed())
		})
	})
})

func dstActorOperations(s *dstSimulation, actors []*dstActor, template string) []*dstOperation {
	GinkgoHelper()
	var operations []*dstOperation
	for _, actor := range actors {
		for _, operation := range s.aap.operations {
			if operation.owner == actor.owner && operation.launch.template == template {
				operations = append(operations, operation)
			}
		}
	}
	return operations
}

func dstActorJobIDIfPresent(s *dstSimulation, actor *dstActor, template string) int {
	GinkgoHelper()
	for id, operation := range s.aap.operations {
		if operation.owner == actor.owner && operation.launch.template == template {
			return id
		}
	}
	return 0
}

func dstExpectQueueOrder(operations []*dstOperation, sequence func(*dstOperation) int, when func(*dstOperation) time.Time) {
	GinkgoHelper()
	ordered := slices.Clone(operations)
	slices.SortFunc(ordered, func(a, b *dstOperation) int { return sequence(a) - sequence(b) })
	for i := 1; i < len(ordered); i++ {
		Expect(when(ordered[i-1]).After(when(ordered[i]))).To(BeFalse())
	}
}
