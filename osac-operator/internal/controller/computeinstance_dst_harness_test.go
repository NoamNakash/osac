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
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"
	mc "sigs.k8s.io/multicluster-runtime/pkg/multicluster"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"

	"github.com/osac-project/osac/osac-operator/api/v1alpha1"
	"github.com/osac-project/osac/osac-operator/internal/networktask"
)

const (
	dstVMName      = "dst-vm"
	dstAPIID       = "dst-api-id"
	dstNamespace   = "dst-workloads"
	dstTenant      = "dst-tenant"
	dstProvision   = "dst-provision"
	dstDeprovision = "dst-deprovision"
	dstPoll        = 2 * time.Second
)

type dstManager struct {
	mcmanager.Manager
	target cluster.Cluster
}

func (m dstManager) GetCluster(_ context.Context, name mc.ClusterName) (cluster.Cluster, error) {
	if name != mcmanager.LocalCluster {
		return nil, fmt.Errorf("unexpected cluster %q", name)
	}
	return m.target, nil
}

type dstCluster struct {
	cluster.Cluster
	cached        client.Client
	authoritative client.Reader
}

func (c dstCluster) GetClient() client.Client    { return c.cached }
func (c dstCluster) GetAPIReader() client.Reader { return c.authoritative }

type dstEvent struct {
	owner dstOwner
	at    time.Time
	order int
	name  string
	run   func()
}

type dstSimulation struct {
	ctx                  context.Context
	start                time.Time
	clock                *clocktesting.FakeClock
	rng                  *rand.Rand
	events               []dstEvent
	eventsRun            int
	actorWork            map[dstOwner]int
	sharedWork           int
	scenario             string
	seed                 uint64
	budget               dstBudget
	phase                string
	pendingFaults        map[string]bool
	trace                []string
	store                client.Client
	persistence          *dstPersistence
	target               *dstCluster
	aap                  *dstAAP
	transport            *dstTransport
	engine               *networktask.Engine
	reconciler           *ComputeInstanceReconciler
	key                  client.ObjectKey
	resources            []client.Object
	owner                dstOwner
	evidence             dstOwnershipEvidence
	checkpoint           func(dstCheckpoint)
	controllerEpoch      int
	actors               map[client.ObjectKey]*dstActor
	actorsByOwner        map[dstOwner]*dstActor
	provisionAccepted    bool
	ready                bool
	deleted              bool
	retryDelay           time.Duration
	removeResourcesAfter time.Duration
}

// dstActor is one ComputeInstance controller lifecycle in a shared simulated
// world. Actors share the simulation's store, clock, scheduler and AAP model.
type dstActor struct {
	sim        *dstSimulation
	key        client.ObjectKey
	owner      dstOwner
	vmName     string
	resourceNS string
	reconciler *ComputeInstanceReconciler
	resources  []client.Object
	ready      bool
	deleted    bool
	retryDelay time.Duration
}

func newDSTSimulation(ctx context.Context, scenario string, seed uint64, revision string) *dstSimulation {
	GinkgoHelper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, kubevirtv1.AddToScheme} {
		Expect(add(scheme)).To(Succeed())
	}
	dvGVK := dataVolumeListGVK
	dvGVK.Kind = "DataVolume"
	scheme.AddKnownTypeWithName(dvGVK, &unstructured.Unstructured{})
	scheme.AddKnownTypeWithName(dataVolumeListGVK, &unstructured.UnstructuredList{})
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ci := &v1alpha1.ComputeInstance{ObjectMeta: metav1.ObjectMeta{
		Namespace: "dst-control", Name: dstVMName, UID: types.UID("dst-compute-uid"),
		Labels:      map[string]string{osacComputeInstanceIDLabel: dstAPIID},
		Annotations: map[string]string{osacTenantKey: dstTenant},
	}}
	tenant := &v1alpha1.Tenant{
		ObjectMeta: metav1.ObjectMeta{Namespace: ci.Namespace, Name: dstTenant},
		Status:     v1alpha1.TenantStatus{Phase: v1alpha1.TenantPhaseReady, Namespace: dstNamespace},
	}
	tenant.SetStatusCondition(v1alpha1.TenantConditionClusterStorageReady, metav1.ConditionTrue, "Ready", "")
	sentinels := []client.Object{
		&corev1.Secret{ObjectMeta: dstSentinelMeta("dst-secret", "dst-sentinel-secret")},
		&kubevirtv1.VirtualMachine{ObjectMeta: dstSentinelMeta(dstVMName, "dst-sentinel-vm")},
	}
	// The plain tracker avoids apply-field handling of KubeVirt uint64 fields.
	tracker := clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(tracker).
		WithStatusSubresource(ci, tenant).
		WithIndex(&v1alpha1.ExternalIPAttachment{}, autoExternalIPAttachmentOwnerIndexField, func(obj client.Object) []string {
			return autoExternalIPAttachmentOwnerIndexValues(obj.(*v1alpha1.ExternalIPAttachment))
		}).
		WithObjects(ci, tenant).WithObjects(sentinels...).Build()
	provider := &dstAAP{wlFakeAAP: newWLFakeAAP(), operations: make(map[int]*dstOperation)}
	clock := clocktesting.NewFakeClock(start)
	persistence := &dstPersistence{Client: store}
	target := &dstCluster{cached: store, authoritative: store}
	sim := &dstSimulation{
		ctx: ctx, scenario: scenario, seed: seed, start: start, budget: dstDefaultBudget, pendingFaults: make(map[string]bool), removeResourcesAfter: 3 * time.Second, clock: clock, rng: rand.New(rand.NewPCG(seed, 0)),
		store: store, persistence: persistence, target: target, aap: provider, key: client.ObjectKeyFromObject(ci),
		owner:    dstOwner{apiID: dstAPIID, uid: ci.UID, tenant: dstTenant},
		evidence: dstOwnershipEvidence{settled: make(map[int]bool), removed: make(map[types.UID]bool)},
		actors:   make(map[client.ObjectKey]*dstActor), actorsByOwner: make(map[dstOwner]*dstActor),
	}
	sim.record("scenario=%s seed=%d revision=%s providerNetworking=false poll=%s maxEvents=%d maxVirtualTime=%s instance=%s uid=%s apiID=%s",
		scenario, seed, revision, dstPoll, sim.budget.maxEvents, sim.budget.maxVirtualTime, sim.key, ci.UID, dstAPIID)
	persistence.record = sim.record
	provider.sim = sim
	defaultActor := &dstActor{sim: sim, key: sim.key, owner: sim.owner, vmName: dstVMName, resourceNS: dstNamespace, reconciler: sim.reconciler}
	sim.actors[sim.key], sim.actorsByOwner[sim.owner] = defaultActor, defaultActor
	for _, sentinel := range sentinels {
		Expect(store.Get(ctx, client.ObjectKeyFromObject(sentinel), sentinel)).To(Succeed())
		sim.evidence.sentinels = append(sim.evidence.sentinels, sentinel)
	}
	sim.startController()
	return sim
}

func (s *dstSimulation) addActor(key client.ObjectKey, tenant, targetNamespace, apiID string, uid types.UID, vmName string) *dstActor {
	GinkgoHelper()
	owner := dstOwner{apiID: apiID, uid: uid, tenant: tenant}
	if _, exists := s.actors[key]; exists {
		s.fail("duplicate actor key %s", key)
	}
	ci := &v1alpha1.ComputeInstance{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace, Name: key.Name, UID: uid,
		Labels:      map[string]string{osacComputeInstanceIDLabel: apiID},
		Annotations: map[string]string{osacTenantKey: tenant},
	}}
	if err := s.store.Create(s.ctx, ci); err != nil {
		s.fail("create actor ComputeInstance %s: %v", key, err)
	}
	t := &v1alpha1.Tenant{}
	err := s.store.Get(s.ctx, client.ObjectKey{Namespace: key.Namespace, Name: tenant}, t)
	if apierrors.IsNotFound(err) {
		t = &v1alpha1.Tenant{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: tenant},
			Status:     v1alpha1.TenantStatus{Phase: v1alpha1.TenantPhaseReady, Namespace: targetNamespace},
		}
		t.SetStatusCondition(v1alpha1.TenantConditionClusterStorageReady, metav1.ConditionTrue, "Ready", "")
		if err := s.store.Create(s.ctx, t); err != nil {
			s.fail("create actor Tenant %s/%s: %v", key.Namespace, tenant, err)
		}
	} else if err != nil {
		s.fail("read actor Tenant %s/%s: %v", key.Namespace, tenant, err)
	} else if t.Status.Namespace != targetNamespace {
		s.fail("actor tenant %s/%s target namespace mismatch", key.Namespace, tenant)
	}
	actor := &dstActor{sim: s, key: key, owner: owner, vmName: vmName, resourceNS: targetNamespace}
	s.actors[key], s.actorsByOwner[owner] = actor, actor
	s.startActorController(actor)
	s.record("actor registered key=%s tenant=%s apiID=%s uid=%s targetNamespace=%s", key, tenant, apiID, uid, targetNamespace)
	return actor
}

func (s *dstSimulation) startActorController(actor *dstActor) {
	actor.reconciler = &ComputeInstanceReconciler{
		Client: s.persistence, APIReader: s.store, Scheme: s.store.Scheme(), Recorder: events.NewFakeRecorder(100),
		mgr: dstManager{target: s.target}, Engine: s.engine,
		ProvisionTemplate: dstProvision, DeprovisionTemplate: dstDeprovision,
		TenantNamespace: actor.key.Namespace, NetworkingNamespace: actor.key.Namespace,
		StatusPollInterval: dstPoll, targetCluster: mcmanager.LocalCluster, now: s.clock.Now,
	}
}

func (a *dstActor) reconcile() {
	s := a.sim
	epoch := s.controllerEpoch
	req := mcreconcile.Request{Request: reconcile.Request{NamespacedName: a.key}, ClusterName: mcmanager.LocalCluster}
	if s.transport == nil {
		result, err := a.reconciler.Reconcile(s.ctx, req)
		a.reconcileFinished(epoch, result, err)
		return
	}
	if err := s.transport.deliverActor(a.key.String(), a.owner, func(ctx context.Context) func() {
		result, err := a.reconciler.Reconcile(ctx, req)
		return func() { a.reconcileFinished(epoch, result, err) }
	}); err != nil {
		s.fail("actor reconcile %s: %v", a.key, err)
	}
}

func (a *dstActor) reconcileFinished(epoch int, result reconcile.Result, err error) {
	s := a.sim
	s.record("actor=%s requeueAfter=%s error=%v", a.key, result.RequeueAfter, err)
	switch {
	case err != nil:
		if a.retryDelay == 0 {
			a.retryDelay = time.Second
		}
		delay := a.retryDelay
		a.retryDelay = min(2*a.retryDelay, 8*time.Second)
		s.scheduleOwned(a.owner, delay, 0, "actor retry "+a.key.String(), func() {
			if epoch == s.controllerEpoch {
				a.reconcile()
			}
		})
	default:
		a.retryDelay = 0
		if result.RequeueAfter > 0 {
			s.scheduleOwned(a.owner, result.RequeueAfter, 0, "actor poll "+a.key.String(), func() {
				if epoch == s.controllerEpoch {
					a.reconcile()
				}
			})
		}
	}
	ci := &v1alpha1.ComputeInstance{}
	err = s.store.Get(s.ctx, a.key, ci)
	a.deleted = apierrors.IsNotFound(err)
	if err == nil {
		a.ready = ci.IsStatusConditionTrue(v1alpha1.ComputeInstanceConditionReady)
		s.record("actor state key=%s phase=%s ready=%t finalizer=%t jobs=%v resources=%d", a.key,
			ci.Status.Phase, a.ready, controllerutil.ContainsFinalizer(ci, osacComputeInstanceFinalizer), ci.Status.Jobs, len(a.resources))
	}
	if err != nil && !a.deleted {
		s.fail("observe actor %s: %v", a.key, err)
	}
	if ownershipErr := s.checkOwnership(ci); ownershipErr != nil {
		s.fail("actor %s: %v", a.key, ownershipErr)
	}
}

func (a *dstActor) delete() {
	ci := &v1alpha1.ComputeInstance{}
	if err := a.sim.store.Get(a.sim.ctx, a.key, ci); err != nil {
		a.sim.fail("read actor before deletion %s: %v", a.key, err)
	}
	if err := a.sim.store.Delete(a.sim.ctx, ci); err != nil {
		a.sim.fail("delete actor %s: %v", a.key, err)
	}
	a.sim.schedule(0, "actor deletion observation "+a.key.String(), a.reconcile)
}

func (s *dstSimulation) actorForOwner(owner dstOwner) *dstActor {
	actor := s.actorsByOwner[owner]
	if actor == nil {
		s.fail("unknown actor owner %+v", owner)
	}
	return actor
}

func (s *dstSimulation) startController() {
	if s.transport != nil {
		if err := s.transport.retire(); err != nil {
			s.fail("%v", err)
		}
	}
	s.controllerEpoch++
	s.retryDelay = 0
	var provider networktask.AAPClient = s.aap
	if s.transport != nil {
		provider = &dstControlledAAP{dstAAP: s.aap, transport: s.transport}
	}
	s.engine = networktask.New(s.persistence, s.store, provider, networktask.Config{
		Organization: "dst", PollInterval: dstPoll,
	}).WithClock(s.clock)
	for _, actor := range s.actors {
		s.startActorController(actor)
	}
	if actor := s.actors[s.key]; actor != nil {
		s.reconciler = actor.reconciler
	}
}

func (s *dstSimulation) record(format string, args ...any) {
	s.trace = append(s.trace, fmt.Sprintf("%s %s", s.clock.Since(s.start), fmt.Sprintf(format, args...)))
}

func (s *dstSimulation) traceText() string { return strings.Join(s.trace, "\n") }

func (s *dstSimulation) fail(format string, args ...any) {
	GinkgoHelper()
	Fail(fmt.Sprintf("%s\ntrace:\n%s", fmt.Sprintf(format, args...), s.traceText()))
}

func (s *dstSimulation) schedule(delay time.Duration, name string, run func()) {
	s.scheduleOrdered(delay, 0, name, run)
}

func (s *dstSimulation) scheduleOrdered(delay time.Duration, order int, name string, run func()) {
	s.scheduleOwned(dstOwner{}, delay, order, name, run)
}

func (s *dstSimulation) scheduleOwned(owner dstOwner, delay time.Duration, order int, name string, run func()) {
	s.events = append(s.events, dstEvent{owner: owner, at: s.clock.Now().Add(delay), order: order, name: name, run: run})
}

func (s *dstSimulation) drain(afterEvent func()) {
	GinkgoHelper()
	if err := s.runEvents(afterEvent); err != nil {
		s.fail("%s", err)
	}
}

func (s *dstSimulation) runEvents(afterEvent func()) (err error) {
	defer func() {
		if failure := recover(); failure != nil {
			if stop, ok := failure.(*dstBudgetStop); ok {
				err = stop.err
				return
			}
			panic(failure)
		}
	}()
	s.recordPhase()
	for len(s.events) > 0 {
		slices.SortStableFunc(s.events, func(a, b dstEvent) int {
			if byTime := a.at.Compare(b.at); byTime != 0 {
				return byTime
			}
			return cmp.Compare(a.order, b.order)
		})
		if s.eventsRun >= s.globalWorkLimit() {
			return s.budgetFailure("event limit")
		}
		if s.events[0].at.Sub(s.start) > s.budget.maxVirtualTime {
			return s.budgetFailure("virtual time limit")
		}
		tied := 1
		for tied < len(s.events) && s.events[tied].at.Equal(s.events[0].at) && s.events[tied].order == s.events[0].order {
			tied++
		}
		i := s.rng.IntN(tied)
		e := s.events[i]
		s.consumeOwned(e.owner, e.name)
		s.events = slices.Delete(s.events, i, i+1)
		s.clock.SetTime(e.at)
		s.record("event=%s", e.name)
		e.run()
		s.observe()
		afterEvent()
		s.recordPhase()
	}
	if s.transport != nil {
		if err := s.transport.checkDrained(); err != nil {
			return s.drainFailure(err.Error())
		}
	}
	if len(s.pendingFaults) != 0 {
		return s.drainFailure("event queue drained before faults ended")
	}
	if s.aap.backlog != nil {
		if err := s.aap.backlog.checkDrained(); err != nil {
			return s.drainFailure(err.Error())
		}
	}
	if len(s.pendingLaunchReceipts()) != 0 {
		return s.drainFailure("event queue drained with received provisioning intent")
	}
	return nil
}

func (s *dstSimulation) reconcile() {
	defer func() {
		if stopped := recover(); stopped != nil {
			if stopped != dstControllerCrash {
				panic(stopped)
			}
			s.restartController()
		}
	}()
	epoch := s.controllerEpoch
	req := mcreconcile.Request{
		Request: reconcile.Request{NamespacedName: s.key}, ClusterName: mcmanager.LocalCluster,
	}
	if s.transport != nil {
		if s.checkpoint != nil {
			s.fail("controlled AAP calls require scheduler-owned interruptions")
		}
		reconciler := s.reconciler
		err := s.transport.deliver(s.key.String(), func(ctx context.Context) func() {
			result, err := reconciler.Reconcile(ctx, req)
			return func() { s.reconcileFinished(epoch, result, err) }
		})
		if err != nil {
			s.fail("%v", err)
		}
		return
	}
	result, err := s.reconciler.Reconcile(s.ctx, req)
	s.reconcileFinished(epoch, result, err)
}

func (s *dstSimulation) restartController() {
	s.record("controller crashed epoch=%d", s.controllerEpoch)
	s.startController()
	s.schedule(0, "reconcile after restart", s.reconcile)
}

func (s *dstSimulation) reconcileFinished(epoch int, result reconcile.Result, err error) {
	s.record("requeueAfter=%s error=%v", result.RequeueAfter, err)
	s.scheduleRequeue(result, err, func() {
		if epoch == s.controllerEpoch {
			s.reconcile()
		}
	})
}

func (s *dstSimulation) scheduleRequeue(result reconcile.Result, err error, run func()) {
	switch {
	case err != nil:
		if s.retryDelay == 0 {
			s.retryDelay = time.Second
		}
		s.schedule(s.retryDelay, "retry", run)
		s.retryDelay = min(2*s.retryDelay, 8*time.Second)
	default:
		s.retryDelay = 0
		if result.RequeueAfter > 0 {
			s.schedule(result.RequeueAfter, "poll", run)
		}
	}
}

func (s *dstSimulation) delete() {
	ci := &v1alpha1.ComputeInstance{}
	if err := s.store.Get(s.ctx, s.key, ci); err != nil {
		s.fail("read before deletion: %v", err)
	}
	if err := s.store.Delete(s.ctx, ci); err != nil {
		s.fail("request deletion: %v", err)
	}
	s.schedule(0, "delete observation", s.reconcile)
}

func (s *dstSimulation) createResourcesFor(actor *dstActor) {
	owner := actor.owner
	resourcePrefix := ""
	if actor.vmName != dstVMName {
		resourcePrefix = actor.vmName + "-"
	}
	metadata := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: actor.resourceNS, Name: name, UID: types.UID(name + "-uid"),
			Labels:      map[string]string{computeInstanceIDVMLabel: owner.apiID, osacComputeInstanceNameLabel: actor.vmName},
			Annotations: map[string]string{osacTenantKey: owner.tenant}}
	}
	dv := &unstructured.Unstructured{}
	gv := dataVolumeListGVK.GroupVersion().WithKind("DataVolume")
	dv.SetGroupVersionKind(gv)
	dv.SetNamespace(actor.resourceNS)
	dv.SetName(resourcePrefix + "dst-disk")
	dv.SetUID("dst-disk-uid")
	dv.SetLabels(metadata("dst-disk").Labels)
	dv.SetAnnotations(metadata("dst-disk").Annotations)
	actor.resources = []client.Object{
		&kubevirtv1.VirtualMachine{ObjectMeta: metadata(actor.vmName), Status: kubevirtv1.VirtualMachineStatus{
			PrintableStatus: kubevirtv1.VirtualMachineStatusRunning,
			Conditions:      []kubevirtv1.VirtualMachineCondition{{Type: kubevirtv1.VirtualMachineReady, Status: corev1.ConditionTrue}},
		}},
		&kubevirtv1.VirtualMachineInstance{ObjectMeta: metadata(actor.vmName), Status: kubevirtv1.VirtualMachineInstanceStatus{Phase: kubevirtv1.Running}},
		&corev1.Pod{ObjectMeta: metadata(resourcePrefix + "dst-launcher")},
		&corev1.Secret{ObjectMeta: metadata(resourcePrefix + "dst-secret")},
		dv,
	}
	for i, obj := range actor.resources {
		obj.SetUID(types.UID(fmt.Sprintf("%s-resource-%d", owner.uid, i)))
		if err := s.store.Create(s.ctx, obj); err != nil {
			s.fail("create %T %s: %v", obj, client.ObjectKeyFromObject(obj), err)
		}
		s.evidence.created = append(s.evidence.created, dstCreatedResource{
			owner: owner, object: obj.DeepCopyObject().(client.Object),
		})
		s.record("created %T %s uid=%s owner=%s", obj, client.ObjectKeyFromObject(obj), obj.GetUID(), owner.apiID)
	}
	if actor == s.actors[s.key] {
		s.resources = actor.resources
	}
}

func (s *dstSimulation) allActorResources() []client.Object {
	var resources []client.Object
	for key, actor := range s.actors {
		if key == s.key {
			resources = append(resources, s.resources...)
			continue
		}
		resources = append(resources, actor.resources...)
	}
	return resources
}

func (s *dstSimulation) observe() {
	ci := &v1alpha1.ComputeInstance{}
	err := s.store.Get(s.ctx, s.key, ci)
	if err != nil && !apierrors.IsNotFound(err) {
		s.fail("observe ComputeInstance: %v", err)
	}
	s.deleted = apierrors.IsNotFound(err)
	finalizer := controllerutil.ContainsFinalizer(ci, osacComputeInstanceFinalizer)
	if err := s.checkOwnership(ci); err != nil {
		s.fail("%s", err)
	}
	s.ready = ci.IsStatusConditionTrue(v1alpha1.ComputeInstanceConditionReady)
	// Condition and phase timestamps are written by production wall-clock
	// helpers. The baseline observes their transitions, which do not use
	// those timestamps to schedule work.
	s.record("phase=%s ready=%t finalizer=%t deleted=%t resources=%d", ci.Status.Phase, s.ready, finalizer, s.deleted, len(s.resources))
	for _, job := range ci.Status.Jobs {
		s.record("job status task=%s state=%s", job.Task, job.State)
	}
}
