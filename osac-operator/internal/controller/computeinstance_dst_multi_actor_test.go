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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("ComputeInstance DST multi-VM actors", Label(computeInstanceDSTLabel), func() {
	DescribeTable("keeps interleaved tenant lifecycles tied to their owners",
		func(ctx SpecContext, count int) {
			replayDSTScenario(ctx, fmt.Sprintf("multi-actor-count-%d", count), func(s *dstSimulation) {
				transport := newDSTTransport(s)
				s.transport = transport
				s.startController()
				defer func() { Expect(transport.retire()).To(Succeed()) }()

				actors := dstMultiActors(s, count)
				s.aap.provisionDelays = make(map[dstOwner]time.Duration, count)
				transport.responseDelays = make(map[dstOwner]time.Duration, count)
				for i, actor := range actors {
					s.aap.provisionDelays[actor.owner] = time.Duration(3+count-i) * time.Second
					transport.responseDelays[actor.owner] = time.Duration(count-i) * time.Second
					s.scheduleOrdered(0, i, "start actor "+actor.key.String(), actor.reconcile)
				}

				allReady := func() bool { return slices.ContainsFunc(actors, func(a *dstActor) bool { return !a.ready }) == false }
				firstDeleteScheduled, remainingDeleteScheduled := false, false
				coalesced, sawTwoWorkers := false, false
				var firstResponseAt, secondResponseAt time.Time
				s.drain(func() {
					if len(transport.workers) > 1 {
						sawTwoWorkers = true
					}
					if !coalesced && len(transport.workers) > 0 {
						for _, actor := range actors {
							if transport.workers[actor.key.String()] != nil {
								coalesced = true
								s.scheduleOrdered(0, -1, "redeliver busy actor "+actor.key.String(), actor.reconcile)
								break
							}
						}
					}
					if !firstDeleteScheduled && allReady() {
						for _, actor := range actors {
							dstAssertActorResources(s, actor)
						}
						firstDeleteScheduled = true
						first := actors[0]
						s.schedule(0, "delete first actor while other tenants remain ready", first.delete)
						return
					}
					if count > 1 && firstDeleteScheduled && actors[0].deleted && !remainingDeleteScheduled {
						remainingDeleteScheduled = true
						for _, actor := range actors[1:] {
							Expect(actor.ready).To(BeTrue(), s.traceText())
							dstAssertActorResources(s, actor)
						}
						for _, actor := range actors[1:] {
							s.schedule(0, "delete remaining actor "+actor.key.String(), actor.delete)
						}
					}
				})

				Expect(firstDeleteScheduled).To(BeTrue(), s.traceText())
				Expect(coalesced && sawTwoWorkers).To(BeTrue(), s.traceText())
				Expect(strings.Contains(s.traceText(), "coalesced")).To(BeTrue(), s.traceText())
				Expect(actors[0].deleted).To(BeTrue(), s.traceText())
				if count > 1 {
					Expect(slices.ContainsFunc(actors[1:], func(a *dstActor) bool { return a.deleted })).To(BeTrue())
				}
				for _, actor := range actors {
					Expect(actor.resources).To(BeEmpty(), s.traceText())
					Expect(actor.deleted).To(BeTrue(), s.traceText())
					Expect(s.aap.canStillCreateFor(actor.owner)).To(BeFalse(), s.traceText())
					provisionID := dstActorJobID(s, actor, dstProvision)
					Expect(provisionID).To(BeNumerically(">", 0))
					Expect(s.aap.operations[provisionID].owner).To(Equal(actor.owner))
				}
				Expect(actors[0].vmName).To(Equal(actors[1].vmName))
				Expect(actors[0].resourceNS).NotTo(Equal(actors[1].resourceNS))
				Expect(transport.workers).To(BeEmpty(), s.traceText())
				firstResponseAt = dstFirstCallResponseAt(transport, actors[0])
				secondResponseAt = dstFirstCallResponseAt(transport, actors[1])
				Expect(secondResponseAt.Before(firstResponseAt)).To(BeTrue(), s.traceText())
				firstProvision := s.aap.operations[dstActorJobID(s, actors[0], dstProvision)]
				secondProvision := s.aap.operations[dstActorJobID(s, actors[1], dstProvision)]
				Expect(secondProvision.settledAt.Before(firstProvision.settledAt)).To(BeTrue(), s.traceText())
				s.expectCleanProvider()
			})
		},
		Entry("two actors", 2),
		Entry("four actors", 4),
		Entry("sixteen actors", 16),
	)

	It("detects a cross-owner effect when the simulated UID fence is bypassed", func(ctx SpecContext) {
		replayDSTScenario(ctx, "multi-actor-unsafe-cross-owner-effect", func(s *dstSimulation) {
			transport := newDSTTransport(s)
			s.transport = transport
			s.startController()
			defer func() { Expect(transport.retire()).To(Succeed()) }()
			actors := dstMultiActors(s, 2)
			for i, actor := range actors {
				s.scheduleOrdered(0, i, "start actor "+actor.key.String(), actor.reconcile)
			}
			s.drain(func() {})
			victim := actors[1].resources[0].DeepCopyObject().(client.Object)
			// Deliberately bypass removeOwnedResources' owner and UID checks.
			Expect(s.store.Delete(s.ctx, victim)).To(Succeed())
			s.expectViolation(dstLifecycleViolation, "provider resource changed outside its owner's effects")
		})
	})
})

func dstMultiActors(s *dstSimulation, count int) []*dstActor {
	GinkgoHelper()
	Expect(count).To(BeNumerically(">=", 2))
	actors := make([]*dstActor, 0, count)
	actors = append(actors, s.actors[s.key])
	actors[0].resourceNS = dstNamespace
	actors[0].vmName = dstVMName
	for i := 1; i < count; i++ {
		tenant, ciNamespace, targetNamespace := "dst-tenant-b", "dst-tenant-b", "dst-workloads-b"
		vmName := fmt.Sprintf("dst-vm-%02d", i)
		if i == 1 {
			vmName = dstVMName
		}
		if i%2 == 0 {
			tenant, ciNamespace, targetNamespace = dstTenant, s.key.Namespace, dstNamespace
		}
		key := client.ObjectKey{Namespace: ciNamespace, Name: vmName}
		actor := s.addActor(key, tenant, targetNamespace, fmt.Sprintf("dst-api-%02d", i), types.UID(fmt.Sprintf("dst-uid-%02d", i)), vmName)
		actors = append(actors, actor)
		if i == 1 || i == 2 {
			dstAddActorSentinel(s, actor, i)
		}
	}
	return actors
}

func dstAddActorSentinel(s *dstSimulation, actor *dstActor, id int) {
	GinkgoHelper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: actor.resourceNS, Name: "dst-tenant-sentinel", UID: types.UID(fmt.Sprintf("sentinel-%d", id)),
		Labels:      map[string]string{computeInstanceIDVMLabel: "sentinel-api-id"},
		Annotations: map[string]string{osacTenantKey: "sentinel-tenant"},
	}}
	Expect(s.store.Create(s.ctx, secret)).To(Succeed())
	s.evidence.sentinels = append(s.evidence.sentinels, secret.DeepCopy())
}

func dstAssertActorResources(s *dstSimulation, actor *dstActor) {
	GinkgoHelper()
	Expect(actor.resources).To(HaveLen(5), s.traceText())
	for _, resource := range actor.resources {
		Expect(resource.GetNamespace()).To(Equal(actor.resourceNS))
		Expect(resource.GetLabels()[computeInstanceIDVMLabel]).To(Equal(actor.owner.apiID))
		Expect(resource.GetAnnotations()[osacTenantKey]).To(Equal(actor.owner.tenant))
		Expect(resource.GetLabels()[osacComputeInstanceNameLabel]).To(Equal(actor.vmName))
	}
}

func dstActorJobID(s *dstSimulation, actor *dstActor, template string) int {
	GinkgoHelper()
	for id, op := range s.aap.operations {
		if op.owner == actor.owner && op.launch.template == template {
			return id
		}
	}
	Fail(fmt.Sprintf("no %s job for actor %s", template, actor.key))
	return 0
}

func dstFirstCallResponseAt(transport *dstTransport, actor *dstActor) time.Time {
	GinkgoHelper()
	var selected *dstCall
	for _, call := range transport.calls {
		if call.worker.owner == actor.owner && (selected == nil || call.id < selected.id) {
			selected = call
		}
	}
	Expect(selected).NotTo(BeNil())
	Expect(selected.clientAt.IsZero()).To(BeFalse())
	return selected.clientAt
}
