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
	"errors"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

type dstCheckpoint string

const (
	dstBeforeCreate          dstCheckpoint = "before-first-reconcile"
	dstFinalizedCreate       dstCheckpoint = "creation-finalizer-written"
	dstProvisionReserved     dstCheckpoint = "provision-reserved"
	dstProvisionAccepted     dstCheckpoint = "provision-accepted"
	dstProvisionIdentified   dstCheckpoint = "provision-job-id-written"
	dstProvisionSucceeded    dstCheckpoint = "provision-success-written"
	dstReadyWritten          dstCheckpoint = "readiness-written"
	dstProvisionObserved     dstCheckpoint = "provision-reconcile-returned"
	dstDeprovisionReserved   dstCheckpoint = "deprovision-reserved"
	dstDeprovisionAccepted   dstCheckpoint = "deprovision-accepted"
	dstDeprovisionIdentified dstCheckpoint = "deprovision-job-id-written"
	dstDeprovisionSucceeded  dstCheckpoint = "deprovision-success-written"
	dstFinalizedDelete       dstCheckpoint = "deletion-finalizer-removed"
	dstControllerCrash       dstCheckpoint = "simulated-controller-crash"
)

type dstOperation struct {
	launch             wlLaunch
	owner              dstOwner
	actor              *dstActor
	visibleAt          time.Time
	acceptedAt         time.Time
	executionStartedAt time.Time
	settledAt          time.Time
	requestSequence    int
	executionSequence  int
	canCreate          bool
	staged             *dstLaunchRequest
}

type dstAAP struct {
	*wlFakeAAP
	sim *dstSimulation
	// This ledger retains provider work even when job discovery cannot see it.
	operations            map[int]*dstOperation
	launchRequests        map[int]*dstLaunchRequest
	stagedJobs            map[int]*dstLaunchRequest
	discover              func(label string, jobs []aap.Job, err error)
	discoveryControl      string
	discoveryError        error
	loseProvisionResponse bool
	hideProvisionFor      time.Duration
	failDiscovery         int
	failDeprovision       int
	lateProvision         bool
	cancelRequests        []string
	missedDiscoveries     int
	failedDiscoveries     int
	// Optional delay between late provisioning effects and terminal status.
	provisionSettlementLag time.Duration
	provisionDelays        map[dstOwner]time.Duration
	backlog                *dstAAPBacklog
}

func (s *dstSimulation) atCheckpoint(checkpoint dstCheckpoint) {
	if s.checkpoint != nil {
		s.checkpoint(checkpoint)
	}
}

func (a *dstAAP) LaunchJobTemplate(ctx context.Context, req aap.LaunchJobTemplateRequest) (*aap.LaunchJobTemplateResponse, error) {
	return a.launch(ctx, req, nil)
}

func (a *dstAAP) launch(ctx context.Context, req aap.LaunchJobTemplateRequest, staged *dstLaunchRequest) (*aap.LaunchJobTemplateResponse, error) {
	resp, err := a.wlFakeAAP.LaunchJobTemplate(ctx, req)
	if err != nil {
		return nil, err
	}
	job := a.launches[len(a.launches)-1]
	if job.label == "" {
		a.sim.fail("provider accepted an unlabeled operation")
	}
	network, _ := job.vars["vm_network"].(map[string]any)
	labels, _ := network["labels"].(map[string]any)
	resource, _ := job.vars["resource"].(map[string]any)
	metadata, _ := resource["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	apiID, _ := labels[computeInstanceIDVMLabel].(string)
	uid, _ := metadata["uid"].(string)
	tenant, _ := annotations[osacTenantKey].(string)
	owner := dstOwner{apiID: apiID, uid: types.UID(uid), tenant: tenant}
	actor := a.sim.actorForOwner(owner)
	if staged != nil && staged.owner != owner {
		a.sim.fail("provider model: staged launch owner=%+v does not match request owner=%+v", staged.owner, owner)
	}
	if network["namespace"] != actor.resourceNS {
		a.sim.fail("lifecycle invariant: job %d changed resource ownership: owner=%+v namespace=%v", job.id, owner, network["namespace"])
	}
	op := &dstOperation{
		launch: job, owner: owner, actor: actor, visibleAt: a.sim.clock.Now(), acceptedAt: a.sim.clock.Now(), staged: staged,
	}
	if staged != nil {
		op.requestSequence = staged.requestSequence
	}
	a.sim.evidence.accepted = append(a.sim.evidence.accepted, dstAcceptedOperation{
		id: job.id, owner: owner, creates: job.template == dstProvision,
	})
	a.operations[job.id] = op
	a.sim.record("job=%d template=%s label=%s owner=%s accepted", job.id, job.template, job.label, op.owner.apiID)
	switch job.template {
	case dstProvision:
		if actor.owner == a.sim.owner {
			a.sim.provisionAccepted = true
		}
		op.canCreate = true
		op.visibleAt = op.visibleAt.Add(a.hideProvisionFor)
		if a.backlog == nil {
			a.scheduleProvision(op)
		} else {
			a.backlog.enqueueExecution(op)
		}
		a.sim.atCheckpoint(dstProvisionAccepted)
		if a.loseProvisionResponse {
			a.loseProvisionResponse = false
			a.sim.record("job=%d accepted response lost", job.id)
			return nil, errors.New("simulated response lost after provider accepts launch")
		}
	case dstDeprovision:
		if a.lateProvision && a.canStillCreateFor(owner) {
			a.sim.fail("deprovision started while an accepted provision could still create resources")
		}
		if a.backlog == nil {
			a.scheduleDeprovision(op)
		} else {
			a.backlog.enqueueExecution(op)
		}
		a.sim.atCheckpoint(dstDeprovisionAccepted)
	default:
		a.sim.fail("unexpected job template %q", job.template)
	}
	return resp, nil
}

func (a *dstAAP) ListJobsByLabel(ctx context.Context, label string) (visible []aap.Job, err error) {
	if a.discover != nil {
		defer func() { a.discover(label, visible, err) }()
	}
	if a.discoveryError != nil {
		err := a.discoveryError
		a.discoveryError = nil
		a.sim.record("control=%s label=%s error=%v", a.discoveryControl, label, err)
		return nil, err
	}
	jobs, err := a.wlFakeAAP.ListJobsByLabel(ctx, label)
	if err != nil {
		return nil, err
	}
	for _, job := range jobs {
		op := a.operations[job.ID]
		if op.launch.template == dstProvision && a.failDiscovery > 0 {
			a.failDiscovery--
			a.failedDiscoveries++
			a.sim.record("job discovery fails label=%s", label)
			return nil, errors.New("simulated temporary job discovery failure")
		}
		if a.sim.clock.Now().Before(op.visibleAt) {
			a.missedDiscoveries++
			continue
		}
		visible = append(visible, job)
	}
	a.sim.record("discovery label=%s visible=%d", label, len(visible))
	return visible, nil
}

func (a *dstAAP) CancelJob(ctx context.Context, id string) error {
	job, err := a.GetJob(ctx, id)
	if err != nil {
		return err
	}
	op := a.operations[job.ID]
	if !a.lateProvision || op.launch.template != dstProvision {
		if err := a.wlFakeAAP.CancelJob(ctx, id); err != nil {
			return err
		}
		if op.launch.template == dstProvision {
			op.canCreate = false
			a.sim.evidence.settled[job.ID] = true
		}
		return nil
	}
	a.cancelRequests = append(a.cancelRequests, id)
	a.sim.record("cancel accepted job=%s provider-status=%s can-create=%t", id, job.Status, op.canCreate)
	// Accept the request. The provider can still finish successfully.
	return nil
}

func (a *dstAAP) canStillCreate() bool {
	for _, op := range a.operations {
		if op.canCreate {
			return true
		}
	}
	return false
}

func (a *dstAAP) canStillCreateFor(owner dstOwner) bool {
	for _, op := range a.operations {
		if op.owner == owner && op.canCreate {
			return true
		}
	}
	return false
}

func (a *dstAAP) scheduleProvision(op *dstOperation) {
	s := a.sim
	id := strconv.Itoa(op.launch.id)
	createAfter := 3 * time.Second
	if delay, ok := a.provisionDelays[op.owner]; ok {
		createAfter = delay
	}
	if a.lateProvision {
		createAfter = 35 * time.Second
		s.scheduleOwned(op.owner, 0, 0, "provision job starts", func() {
			a.requireCommitted(op)
			a.setJobStatus(id, "running")
		})
	} else {
		s.scheduleOwned(op.owner, time.Second, 0, "provision job completes", func() {
			// The synchronous pilot publishes success early to exercise
			// cleanup races. Staged jobs report success with their effects.
			if op.canCreate && op.staged == nil {
				a.setJobStatus(id, "successful")
			}
		})
	}
	s.scheduleOwned(op.owner, createAfter, 0, "provider creates resources", func() {
		if !op.canCreate {
			return
		}
		a.requireCommitted(op)
		if len(op.actor.resources) == 0 {
			s.createResourcesFor(op.actor)
		}
		settle := func() {
			if !op.canCreate {
				return
			}
			s.evidence.settled[op.launch.id] = true
			op.canCreate = false
			op.settledAt = s.clock.Now()
			a.setJobStatus(id, "successful")
			s.record("provision terminal job=%s owner=%s", id, op.owner.apiID)
			if s.transport == nil && op.actor == s.actors[s.key] {
				s.scheduleOwned(op.owner, 0, 0, "VM ready observation", s.reconcile)
			} else {
				s.scheduleOwned(op.owner, 0, 0, "VM ready observation "+op.actor.key.String(), op.actor.reconcile)
			}
		}
		if a.provisionSettlementLag > 0 {
			s.scheduleOwned(op.owner, a.provisionSettlementLag, 0, "provision job becomes terminal", settle)
		} else {
			settle()
		}
	})
}

func (a *dstAAP) scheduleDeprovision(op *dstOperation) {
	s := a.sim
	id := strconv.Itoa(op.launch.id)
	if a.failDeprovision > 0 {
		a.failDeprovision--
		s.scheduleOwned(op.owner, time.Second, 0, "deprovision job fails", func() {
			a.setJobStatus(id, "failed")
			s.record("deprovision terminal job=%s status=failed", id)
		})
		return
	}
	s.scheduleOwned(op.owner, time.Second, 0, "deprovision job completes", func() {
		a.setJobStatus(id, "successful")
	})
	s.scheduleOwned(op.owner, s.removeResourcesAfter, 0, "provider removes resources", func() {
		// The real delete playbook queries resources during execution, after
		// job acceptance. Discover current targets from the store, not the
		// cleanup ledger, so late-created resources remain visible.
		a.removeOwnedResources(op, a.deletionTargets(op))
	})
}

func (a *dstAAP) deletionTargets(op *dstOperation) []client.Object {
	s := a.sim
	volumes := &unstructured.UnstructuredList{}
	volumes.SetGroupVersionKind(dataVolumeListGVK)
	lists := []client.ObjectList{
		&kubevirtv1.VirtualMachineList{}, &kubevirtv1.VirtualMachineInstanceList{},
		&corev1.PodList{}, &corev1.SecretList{}, volumes,
	}
	var targets []client.Object
	for _, list := range lists {
		if err := s.store.List(s.ctx, list, client.InNamespace(op.actor.resourceNS),
			client.MatchingLabels{computeInstanceIDVMLabel: op.owner.apiID}); err != nil {
			s.fail("provider model: discover cleanup targets: %v", err)
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			s.fail("provider model: extract cleanup targets: %v", err)
		}
		current := make([]client.Object, 0, len(items))
		for _, item := range items {
			current = append(current, item.(client.Object))
		}
		slices.SortFunc(current, func(a, b client.Object) int { return cmp.Compare(a.GetName(), b.GetName()) })
		targets = append(targets, current...)
	}
	s.record("cleanup job=%d discovered=%d owner=%s at execution", op.launch.id, len(targets), op.owner.apiID)
	return targets
}

func (a *dstAAP) removeOwnedResources(op *dstOperation, targets []client.Object) {
	s := a.sim
	for _, target := range targets {
		current := target.DeepCopyObject().(client.Object)
		key := client.ObjectKeyFromObject(target)
		err := s.store.Get(s.ctx, key, current)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			s.fail("provider model: read %T %s: %v", current, key, err)
		case current.GetUID() != target.GetUID():
			s.record("stale effect job=%d ignored %T %s oldUID=%s currentUID=%s", op.launch.id, current, key, target.GetUID(), current.GetUID())
			continue
		case current.GetLabels()[computeInstanceIDVMLabel] != op.owner.apiID ||
			current.GetAnnotations()[osacTenantKey] != op.owner.tenant:
			s.fail("lifecycle invariant: deprovision %d attempted to remove another owner's resource", op.launch.id)
		}
		if err := s.store.Delete(s.ctx, current); err != nil {
			s.fail("provider model: remove %T %s: %v", current, key, err)
		}
		s.evidence.removed[current.GetUID()] = true
		op.actor.resources = slices.DeleteFunc(op.actor.resources, func(obj client.Object) bool { return obj.GetUID() == current.GetUID() })
		if op.actor == s.actors[s.key] {
			s.resources = op.actor.resources
		}
	}
}
