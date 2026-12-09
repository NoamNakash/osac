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
	"net/http"
	"slices"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/osac-project/osac/osac-operator/api/v1alpha1"
)

func dstExpectCleanupPending(s *dstSimulation) {
	GinkgoHelper()
	ci := s.instance()
	Expect(ci).NotTo(BeNil(), s.traceText())
	Expect(controllerutil.ContainsFinalizer(ci, osacComputeInstanceFinalizer)).To(BeTrue(), s.traceText())
}

func dstEndpointCalls(t *dstTransport, endpoint dstEndpoint) []*dstCall {
	var calls []*dstCall
	for i := 1; i <= t.nextID; i++ {
		if call := t.calls[i]; call != nil && call.endpoint == endpoint {
			calls = append(calls, call)
		}
	}
	return calls
}

var _ = Describe("ComputeInstance DST congestion observation recovery", Label(computeInstanceDSTLabel), func() {
	It("handles a launch reply delivered after the same job completes", func(ctx SpecContext) {
		replayDSTScenario(ctx, "job-completes-before-launch-reply", func(s *dstSimulation) {
			_, call := dstStartStagedLaunch(s, dstLaunchPlan{
				processAfter: time.Second,
				replyAfter:   7 * time.Second,
			})
			sawCompletedBeforeReply := false
			s.finishLifecycle(func() {
				if s.ready {
					Expect(dstJob(s.instance(), computeInstanceProvisionTask).JobID).To(Equal(strconv.Itoa(call.launch.jobID)))
				}
				op := s.aap.operations[call.launch.jobID]
				if op == nil || op.settledAt.IsZero() || call.clientDone || sawCompletedBeforeReply {
					return
				}
				job, err := s.aap.GetJob(s.ctx, strconv.Itoa(call.launch.jobID))
				Expect(err).NotTo(HaveOccurred())
				Expect(job.Status).To(Equal("successful"))
				Expect(dstJob(s.instance(), computeInstanceProvisionTask).JobID).To(BeEmpty())
				Expect(s.ready).To(BeFalse())
				sawCompletedBeforeReply = true
			})
			Expect(sawCompletedBeforeReply).To(BeTrue())
			dstExpectCommittedLaunch(s, call, dstReplyDelivered)
			op := s.aap.operations[call.launch.jobID]
			Expect(op.settledAt.Before(call.clientAt)).To(BeTrue(), s.traceText)
			Expect(call.clientAt.Before(call.launch.deadline)).To(BeTrue())
			Expect(dstActorOperations(s, []*dstActor{s.actors[s.key]}, dstProvision)).To(HaveLen(1))
			s.expectCleanProvider()
		})
	})

	It("delivers the original Get snapshot after provisioning becomes terminal", func(ctx SpecContext) {
		replayDSTScenario(ctx, "delayed-get-snapshot", func(s *dstSimulation) {
			t, launch := dstStartStagedLaunch(s, dstLaunchPlan{replyAfter: time.Millisecond})
			s.schedule(500*time.Microsecond, "provision job starts", func() {
				s.aap.setJobStatus(strconv.Itoa(launch.launch.jobID), "running")
			})
			t.endpoints = map[dstEndpoint]dstEndpointPlan{
				dstGet: {replyAfter: 5 * time.Second},
			}
			held, oldDelivered, sawReady := false, false, false
			s.drain(func() {
				gets := dstEndpointCalls(t, dstGet)
				if len(gets) == 0 {
					return
				}
				first := gets[0]
				if !first.processedAt.IsZero() && !first.clientDone && s.evidence.settled[launch.launch.jobID] {
					Expect(gets).To(HaveLen(1), s.traceText())
					Expect(t.workers[s.key.String()]).To(BeIdenticalTo(first.worker))
					Expect(s.ready).To(BeFalse(), s.traceText())
					held = true
				}
				if first.clientDone && !oldDelivered {
					Expect(held).To(BeTrue(), s.traceText())
					Expect(first.snapshot.job).NotTo(BeNil())
					Expect(first.snapshot.job.ID).To(Equal(launch.launch.jobID))
					Expect(first.snapshot.job.Status).To(Equal("running"), s.traceText())
					job, err := s.aap.GetJob(s.ctx, strconv.Itoa(launch.launch.jobID))
					Expect(err).NotTo(HaveOccurred())
					Expect(job.Status).To(Equal("successful"))
					Expect(s.ready).To(BeFalse(), s.traceText())
					oldDelivered = true
				}
				if s.ready && !sawReady {
					sawReady = true
					Expect(oldDelivered).To(BeTrue())
					Expect(gets).To(HaveLen(2), s.traceText())
					Expect(gets[1].snapshot.job.ID).To(Equal(launch.launch.jobID))
					Expect(gets[1].snapshot.job.Status).To(Equal("successful"))
					s.schedule(0, "request delete after fresh poll", s.delete)
				}
			})
			Expect(sawReady && oldDelivered).To(BeTrue(), s.traceText())
			dstExpectCommittedLaunch(s, launch, dstReplyDelivered)
			s.expectCleanProvider()
		})
	})

	DescribeTable("accounts for provisioning across cancellation delivery",
		func(ctx SpecContext, immediate bool) {
			replayDSTScenario(ctx, fmt.Sprintf("controlled-cancel-immediate=%t", immediate), func(s *dstSimulation) {
				s.aap.lateProvision = !immediate
				deleteAfter, replyAfter := time.Second, 2*time.Second
				if !immediate {
					// Effects run at t=35s. The Cancel reply at t=36.5s
					// lands after the effects and before terminal status.
					s.aap.provisionSettlementLag = 4 * time.Second
					deleteAfter, replyAfter = 23*time.Second, 13*time.Second
				}
				t, launch := dstStartStagedLaunch(s, dstLaunchPlan{})
				t.endpoints = map[dstEndpoint]dstEndpointPlan{
					dstGet:    {},
					dstCancel: {processAfter: 500 * time.Millisecond, replyAfter: replyAfter},
				}
				s.schedule(deleteAfter, "request delete while provisioning runs", s.delete)
				sawAck, sawEffects := false, false
				s.drain(func() {
					cancels := dstEndpointCalls(t, dstCancel)
					if len(cancels) != 0 && cancels[0].clientDone && !sawAck {
						first := cancels[0]
						Expect(first.clientErr).NotTo(HaveOccurred(), s.traceText())
						Expect(first.processedAt.Before(first.clientAt)).To(BeTrue())
						Expect(sawEffects).To(Equal(!immediate), s.traceText())
						dstExpectCleanupPending(s)
						Expect(s.evidence.settled[launch.launch.jobID]).To(Equal(immediate), s.traceText())
						Expect(s.aap.operations[launch.launch.jobID].canCreate).To(Equal(!immediate))
						sawAck = true
					}
					if len(s.resources) > 0 {
						dstExpectCleanupPending(s)
						sawEffects = true
					}
				})
				Expect(sawAck).To(BeTrue(), s.traceText())
				Expect(sawEffects).To(Equal(!immediate), s.traceText())
				job, err := s.aap.GetJob(s.ctx, strconv.Itoa(launch.launch.jobID))
				Expect(err).NotTo(HaveOccurred())
				if immediate {
					Expect(job.Status).To(Equal("canceled"))
				} else {
					Expect(job.Status).To(Equal("successful"))
				}
				s.expectCleanProvider()
			})
		},
		Entry("acknowledgement allows late provisioning effects", false),
		Entry("immediate terminal cancellation suppresses queued effects", true),
	)

	DescribeTable("recovers after bounded endpoint congestion",
		func(ctx SpecContext, endpoint dstEndpoint, status int) {
			replayDSTScenario(ctx, fmt.Sprintf("outage-%s-%d", endpoint, status), func(s *dstSimulation) {
				s.aap.lateProvision = true
				plan := dstLaunchPlan{}
				switch endpoint {
				case dstLaunchEndpoint:
					plan.held = true
				case dstList:
					plan.loseReply = true
				}
				t, launch := dstStartStagedLaunch(s, plan)
				t.endpoints = map[dstEndpoint]dstEndpointPlan{
					dstGet: {}, dstList: {}, dstCancel: {},
				}
				faultEnded := s.trackFault("endpoint " + string(endpoint))
				outage := fmt.Errorf("simulated %s status %d", endpoint, status)
				if endpoint != dstLaunchEndpoint {
					t.endpoints[endpoint] = dstEndpointPlan{err: outage}
				}
				s.schedule(time.Second, "request delete during endpoint fault", s.delete)
				releaseAfter := 24 * time.Second
				if endpoint == dstLaunchEndpoint || endpoint == dstList {
					releaseAfter = 34 * time.Second
				}
				s.schedule(releaseAfter, "release endpoint fault", func() {
					dstExpectCleanupPending(s)
					if endpoint == dstLaunchEndpoint {
						Expect(launch.launch.stage).To(Equal(dstLaunchQueued))
						Expect(launch.clientErr).To(MatchError("context deadline exceeded"))
						launch.launch.release(t, 0)
					} else {
						failed := dstEndpointCalls(t, endpoint)
						Expect(failed).NotTo(BeEmpty(), s.traceText())
						for _, call := range failed {
							Expect(call.snapshot.err).To(MatchError(outage))
							Expect(call.snapshot.jobs).To(BeNil())
						}
						if endpoint == dstCancel {
							gets := dstEndpointCalls(t, dstGet)
							Expect(gets).NotTo(BeEmpty())
							Expect(gets[0].snapshot.job).NotTo(BeNil())
							Expect(gets[0].snapshot.job.ID).To(Equal(launch.launch.jobID))
						}
						t.endpoints[endpoint] = dstEndpointPlan{}
					}
					faultEnded()
				})
				s.drain(func() {})
				Expect(s.evidence.settled[launch.launch.jobID]).To(BeTrue(), s.traceText())
				if endpoint != dstLaunchEndpoint {
					recovered := slices.ContainsFunc(dstEndpointCalls(t, endpoint), func(call *dstCall) bool {
						return call.clientDone && !call.processedAt.Before(s.start.Add(releaseAfter)) && call.snapshot.err == nil
					})
					Expect(recovered).To(BeTrue(), s.traceText())
				}
				s.record("request counts launch=%d list=%d get=%d cancel=%d",
					len(s.aap.launchRequests), len(dstEndpointCalls(t, dstList)), len(dstEndpointCalls(t, dstGet)), len(dstEndpointCalls(t, dstCancel)))
				s.expectCleanProvider()
			})
		},
		Entry("launch processing stalls", dstLaunchEndpoint, 0),
		Entry("List returns 429", dstList, http.StatusTooManyRequests),
		Entry("List returns 503", dstList, http.StatusServiceUnavailable),
		Entry("Get is unavailable", dstGet, http.StatusServiceUnavailable),
		Entry("Cancel is unavailable while Get succeeds", dstCancel, http.StatusServiceUnavailable),
	)

	It("retires a worker while server work and older snapshots survive restart", func(ctx SpecContext) {
		replayDSTScenario(ctx, "restart-with-in-flight-launch-and-discovery", func(s *dstSimulation) {
			t, launch := dstStartStagedLaunch(s, dstLaunchPlan{processAfter: 3 * time.Second, replyAfter: 8 * time.Second})
			t.endpoints = map[dstEndpoint]dstEndpointPlan{dstList: {replyAfter: 4 * time.Second}}
			var retiredEpoch int
			s.schedule(time.Second, "restart while launch is queued", func() {
				Expect(launch.launch.stage).To(Equal(dstLaunchQueued))
				retiredEpoch = s.controllerEpoch
				s.startController()
				Expect(t.workers).To(BeEmpty(), s.traceText())
				select {
				case <-launch.worker.done:
				default:
					Fail("retired worker still running")
				}
				Expect(s.aap.launchRequests[launch.id]).To(BeIdenticalTo(launch.launch))
				Expect(dstJob(s.instance(), computeInstanceProvisionTask).JobID).To(BeEmpty())
				s.delete()
			})
			s.drain(func() {})
			lists := dstEndpointCalls(t, dstList)
			Expect(lists).To(HaveLen(2), s.traceText())
			Expect(lists[0].snapshot.jobs).To(BeEmpty())
			Expect(lists[0].processedAt.Before(launch.launch.snapshotAt)).To(BeTrue())
			Expect(lists[0].clientAt.After(launch.launch.snapshotAt)).To(BeTrue())
			Expect(lists[1].snapshot.jobs).To(HaveLen(1))
			Expect(lists[1].snapshot.jobs[0].ID).To(Equal(launch.launch.jobID))
			Expect(lists[1].worker.epoch).To(Equal(retiredEpoch + 1))
			Expect(launch.clientDone).To(BeFalse(), s.traceText())
			dstExpectCommittedLaunch(s, launch, dstReplyDropped)
			s.expectCleanProvider()
		})
	})

	It("preserves an existing job and resources when restart retires a Get worker", func(ctx SpecContext) {
		replayDSTScenario(ctx, "restart-after-provider-effects-with-get-in-flight", func(s *dstSimulation) {
			t, launch := dstStartStagedLaunch(s, dstLaunchPlan{})
			t.endpoints = map[dstEndpoint]dstEndpointPlan{dstGet: {replyAfter: 5 * time.Second}}
			var lost *dstCall
			s.schedule(4*time.Second, "restart with existing provisioned resources", func() {
				gets := dstEndpointCalls(t, dstGet)
				Expect(gets).To(HaveLen(1), s.traceText())
				lost = gets[0]
				Expect(lost.clientDone).To(BeFalse())
				Expect(s.evidence.settled[launch.launch.jobID]).To(BeTrue())
				Expect(s.resources).NotTo(BeEmpty())
				accepted, created := len(s.evidence.accepted), len(s.evidence.created)
				s.startController()
				Expect(t.workers).To(BeEmpty())
				Expect(s.evidence.accepted).To(HaveLen(accepted))
				Expect(s.evidence.created).To(HaveLen(created))
				Expect(s.aap.launchRequests[launch.id]).To(BeIdenticalTo(launch.launch))
				Expect(dstJob(s.instance(), computeInstanceProvisionTask).JobID).To(Equal(strconv.Itoa(launch.launch.jobID)))
				s.delete()
			})
			s.drain(func() {})
			Expect(lost).NotTo(BeNil())
			Expect(lost.worker.done).To(BeClosed())
			Expect(lost.clientDone).To(BeFalse(), s.traceText())
			Expect(lost.server).To(BeNil())
			Expect(s.traceText()).To(ContainSubstring(fmt.Sprintf("call=%d late response dropped", lost.id)))
			dstExpectCommittedLaunch(s, launch, dstReplyDelivered)
			s.expectCleanProvider()
		})
	})

	It("keeps a replacement safe from a stale Kubernetes snapshot and old cleanup effect", func(ctx SpecContext) {
		replayDSTScenario(ctx, "replacement-with-controlled-observations", func(s *dstSimulation) {
			t := newDSTTransport(s)
			t.endpoints = map[dstEndpoint]dstEndpointPlan{dstGet: {replyAfter: time.Second}}
			s.transport = t
			s.startController()
			defer func() { Expect(t.retire()).To(Succeed()) }()
			s.replayOldWork()
			s.delete()
			s.drain(func() {})
			s.expectCleanProvider()
		})
	})

	It("drops the original Get response after a same-name replacement is ready", func(ctx SpecContext) {
		replayDSTScenario(ctx, "held-get-across-same-name-replacement", dstRunHeldGetAcrossReplacement)
	})

	It("holds cleanup across stale target snapshots and a competing status write", func(ctx SpecContext) {
		replayDSTScenario(ctx, "congested-cleanup-observation-conflict", dstRunCleanupObservationConflict)
	})
})

func dstRunHeldGetAcrossReplacement(s *dstSimulation) {
	GinkgoHelper()
	const hold = time.Minute
	const tick = time.Millisecond

	original := s.owner
	t, launch := dstStartStagedLaunch(s, dstLaunchPlan{})
	t.endpoints = map[dstEndpoint]dstEndpointPlan{dstGet: {replyAfter: hold}}
	waiting := s.trackFault("hold original Get through same-name replacement")
	var oldGet *dstCall
	var processedAt, retiredAt, deletedAt, readyAt time.Time
	var replacement *v1alpha1.ComputeInstance
	var resources []client.Object
	var launches int
	released := false

	s.drain(func() {
		if oldGet == nil {
			gets := dstEndpointCalls(t, dstGet)
			if len(gets) == 0 || gets[0].processedAt.IsZero() {
				return
			}
			oldGet = gets[0]
			processedAt = oldGet.processedAt
			Expect(oldGet.snapshot.err).NotTo(HaveOccurred())
			Expect(oldGet.snapshot.job).NotTo(BeNil())
			Expect(oldGet.snapshot.job.ID).To(Equal(launch.launch.jobID))
			Expect(oldGet.target).To(Equal(strconv.Itoa(launch.launch.jobID)))
			Expect(oldGet.worker.epoch).To(Equal(s.controllerEpoch))
			Expect(oldGet.clientDone).To(BeFalse())
			Expect(s.instance().UID).To(Equal(original.uid))
			s.schedule(2*time.Second, "retire worker holding the original Get", func() {
				Expect(s.resources).NotTo(BeEmpty(), s.traceText())
				Expect(oldGet.server).NotTo(BeNil())
				Expect(oldGet.clientDone).To(BeFalse())
				t.endpoints[dstGet] = dstEndpointPlan{}
				s.startController()
				Expect(oldGet.worker.done).To(BeClosed())
				Expect(t.workers).To(BeEmpty())
				Expect(s.controllerEpoch).To(Equal(oldGet.worker.epoch + 1))
				retiredAt = s.clock.Now()
				s.delete()
			})
			s.schedule(hold-tick, "snapshot ready replacement before old Get delivery", func() {
				Expect(readyAt.IsZero()).To(BeFalse(), s.traceText())
				Expect(s.ready).To(BeTrue(), s.traceText())
				Expect(oldGet.server).NotTo(BeNil())
				Expect(oldGet.clientDone).To(BeFalse())
				replacement = s.instance().DeepCopy()
				Expect(client.ObjectKeyFromObject(replacement)).To(Equal(s.key))
				Expect(replacement.UID).To(Equal(s.owner.uid))
				Expect(replacement.UID).NotTo(Equal(original.uid))
				Expect(replacement.Labels[osacComputeInstanceIDLabel]).NotTo(Equal(original.apiID))
				Expect(dstJob(replacement, computeInstanceProvisionTask).JobID).NotTo(Equal(oldGet.target))
				Expect(s.resources).To(HaveLen(5))
				for _, resource := range s.resources {
					saved := resource.DeepCopyObject().(client.Object)
					Expect(s.store.Get(s.ctx, client.ObjectKeyFromObject(resource), saved)).To(Succeed())
					Expect(saved.GetLabels()[computeInstanceIDVMLabel]).To(Equal(s.owner.apiID))
					resources = append(resources, saved)
				}
				launches = len(s.aap.launches)
			})
			return
		}

		if deletedAt.IsZero() && s.deleted {
			Expect(retiredAt.IsZero()).To(BeFalse())
			Expect(oldGet.server).NotTo(BeNil())
			Expect(s.resources).To(BeEmpty())
			deletedAt = s.clock.Now()
			s.schedule(tick, "create same-name replacement before old Get delivery", s.beginReplacement)
		}
		if !deletedAt.IsZero() && readyAt.IsZero() && s.ready {
			Expect(s.instance().UID).NotTo(Equal(original.uid))
			Expect(s.resources).NotTo(BeEmpty())
			readyAt = s.clock.Now()
			s.record("replacement ready while original Get call=%d is pending", oldGet.id)
		}
		if released || oldGet.server != nil {
			return
		}

		deliveredAt := s.clock.Now()
		Expect(deliveredAt).To(Equal(processedAt.Add(hold)))
		Expect(processedAt.Before(retiredAt) && retiredAt.Before(deletedAt) &&
			deletedAt.Before(readyAt) && readyAt.Before(deliveredAt)).To(BeTrue(), s.traceText())
		Expect(replacement).NotTo(BeNil(), s.traceText())
		Expect(oldGet.snapshot.job.ID).To(Equal(launch.launch.jobID))
		Expect(oldGet.worker.done).To(BeClosed())
		Expect(oldGet.worker.epoch).To(BeNumerically("<", s.controllerEpoch))
		Expect(oldGet.clientDone).To(BeFalse())
		Expect(oldGet.clientAt.IsZero()).To(BeTrue())
		Expect(s.traceText()).To(ContainSubstring(fmt.Sprintf("call=%d late response dropped", oldGet.id)))
		Expect(s.traceText()).NotTo(ContainSubstring(fmt.Sprintf("call=%d epoch=%d resumed", oldGet.id, oldGet.worker.epoch)))
		Expect(equality.Semantic.DeepEqual(s.instance(), replacement)).To(BeTrue(), s.traceText())
		Expect(s.resources).To(HaveLen(len(resources)))
		for _, saved := range resources {
			live := saved.DeepCopyObject().(client.Object)
			Expect(s.store.Get(s.ctx, client.ObjectKeyFromObject(saved), live)).To(Succeed())
			Expect(equality.Semantic.DeepEqual(live, saved)).To(BeTrue(), "old Get changed %T %s", saved, client.ObjectKeyFromObject(saved))
		}
		Expect(s.aap.launches).To(HaveLen(launches), "old Get started an extra operation")
		released = true
		waiting()
		s.schedule(tick, "delete replacement after old Get dropped", s.delete)
	})

	Expect(released).To(BeTrue(), s.traceText())
	Expect(t.workers).To(BeEmpty())
	s.expectCleanProvider()
}

func dstRunCleanupObservationConflict(s *dstSimulation) {
	GinkgoHelper()
	t := newDSTTransport(s)
	t.endpoints = map[dstEndpoint]dstEndpointPlan{dstGet: {replyAfter: time.Second}}
	s.transport = t
	s.startController()
	defer func() { Expect(t.retire()).To(Succeed()) }()
	s.removeResourcesAfter = 8 * time.Second

	observationsRecovered := s.trackFault("stale target snapshots")
	var frozen []client.Object
	var readFailed, conflict, sawStaleAbsence, sawStalePresence bool
	vmKey := client.ObjectKey{Namespace: dstNamespace, Name: dstVMName}
	s.target.authoritative = &dstCleanupReader{Reader: s.store, beforeGet: func() {
		dstExpectCleanupPending(s)
		readFailed = true
		s.record("authoritative cleanup read unavailable")
	}}
	s.armWriteFault(dstWriteFault{
		name: "cleanup terminal status", mode: dstConflict, status: true,
		matches: func(ci *v1alpha1.ComputeInstance) bool {
			job := dstJob(ci, computeInstanceDeprovisionTask)
			return job != nil && job.State == v1alpha1.NetworkJobStateSucceeded
		},
		check: func(before, after *v1alpha1.ComputeInstance, err error) {
			Expect(apierrors.IsConflict(err)).To(BeTrue(), s.traceText())
			Expect(after.UID).To(Equal(before.UID))
			Expect(after.ResourceVersion).NotTo(Equal(before.ResourceVersion))
			Expect(after.Annotations).To(HaveKeyWithValue("dst.test/concurrent-write", "cleanup terminal status"))
			Expect(dstJob(after, computeInstanceDeprovisionTask).State).NotTo(Equal(v1alpha1.NetworkJobStateSucceeded))
			conflict = true
		},
	})
	s.finishLifecycle(func() {
		if s.ready && frozen == nil {
			for _, resource := range s.resources {
				frozen = append(frozen, resource.DeepCopyObject().(client.Object))
			}
			Expect(frozen).NotTo(BeEmpty())
			s.target.cached = fake.NewClientBuilder().WithScheme(s.store.Scheme()).Build()
		}
		if ci := s.instance(); ci != nil && !ci.DeletionTimestamp.IsZero() && len(s.resources) > 0 {
			if job := dstJob(ci, computeInstanceDeprovisionTask); job != nil &&
				job.State == v1alpha1.NetworkJobStateSucceeded && !sawStaleAbsence {
				Expect(apierrors.IsNotFound(s.target.cached.Get(s.ctx, vmKey, &kubevirtv1.VirtualMachine{}))).To(BeTrue())
				Expect(s.store.Get(s.ctx, vmKey, &kubevirtv1.VirtualMachine{})).To(Succeed())
				dstExpectCleanupPending(s)
				sawStaleAbsence = true
				s.record("cached absence could not finalize live VM")
			}
		}
		if frozen != nil && len(s.resources) == 0 && !sawStalePresence {
			s.target.cached = fake.NewClientBuilder().WithScheme(s.store.Scheme()).WithObjects(frozen...).Build()
			Expect(s.target.cached.Get(s.ctx, vmKey, &kubevirtv1.VirtualMachine{})).To(Succeed())
			Expect(apierrors.IsNotFound(s.store.Get(s.ctx, vmKey, &kubevirtv1.VirtualMachine{}))).To(BeTrue())
			sawStalePresence = true
			s.record("cache still reports removed VM present")
		}
		if s.deleted {
			Expect(s.target.cached.Get(s.ctx, vmKey, &kubevirtv1.VirtualMachine{})).To(Succeed())
			observationsRecovered()
		}
	})
	s.target.cached = s.store
	Expect(readFailed && conflict && sawStaleAbsence && sawStalePresence).To(BeTrue(), s.traceText())
}
