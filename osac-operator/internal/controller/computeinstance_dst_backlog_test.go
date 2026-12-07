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
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2" //nolint:revive,staticcheck
)

const dstBacklogPumpOrder = 1 << 20

type dstQueueProfile struct {
	requestSlots       int
	executionSlots     int
	requestService     time.Duration
	executionService   time.Duration
	deprovisionService time.Duration
}

type dstQueuedLaunch struct {
	sequence  int
	queuedAt  time.Time
	readyAt   time.Time
	request   *dstLaunchRequest
	transport *dstTransport
}

type dstQueuedExecution struct {
	sequence  int
	queuedAt  time.Time
	operation *dstOperation
}

type dstAAPBacklog struct {
	sim                    *dstSimulation
	profile                dstQueueProfile
	requestQueue           []*dstQueuedLaunch
	executionQueue         []*dstQueuedExecution
	activeRequests         int
	activeExecutions       int
	maxActiveRequests      int
	maxActiveExecutions    int
	maxRequestDepth        int
	maxExecutionDepth      int
	nextRequestSequence    int
	nextExecutionSequence  int
	requestPumpScheduled   bool
	executionPumpScheduled bool
	requestPaused          bool
	executionPaused        bool
}

func (a *dstAAP) enableBacklog(profile dstQueueProfile) error {
	if profile.requestSlots <= 0 || profile.executionSlots <= 0 {
		return dstViolationf(dstModelViolation, "AAP backlog requires positive request and execution capacity: requests=%d executions=%d", profile.requestSlots, profile.executionSlots)
	}
	if profile.requestService < 0 || profile.executionService < 0 || profile.deprovisionService < 0 {
		return dstViolationf(dstModelViolation, "AAP backlog service durations cannot be negative")
	}
	a.backlog = &dstAAPBacklog{sim: a.sim, profile: profile}
	a.sim.record("AAP backlog enabled requestSlots=%d executionSlots=%d requestService=%s executionService=%s deprovisionService=%s",
		profile.requestSlots, profile.executionSlots, profile.requestService, profile.executionService, profile.deprovisionService)
	return nil
}

func (b *dstAAPBacklog) enqueueRequest(request *dstLaunchRequest, transport *dstTransport, after time.Duration) {
	GinkgoHelper()
	b.nextRequestSequence++
	request.requestSequence = b.nextRequestSequence
	request.requestQueuedAt = b.sim.clock.Now()
	entry := &dstQueuedLaunch{
		sequence: b.nextRequestSequence, queuedAt: b.sim.clock.Now(),
		readyAt: b.sim.clock.Now().Add(after), request: request, transport: transport,
	}
	b.requestQueue = append(b.requestQueue, entry)
	b.maxRequestDepth = max(b.maxRequestDepth, len(b.requestQueue))
	b.sim.record("AAP request sequence=%d call=%d owner=%s queued depth=%d readyAt=%s",
		entry.sequence, request.id, request.owner.apiID, len(b.requestQueue), entry.readyAt.Sub(b.sim.start))
	b.scheduleRequestPump(0)
}

func (b *dstAAPBacklog) scheduleRequestPump(after time.Duration) {
	if b.requestPumpScheduled || b.requestPaused || b.activeRequests >= b.profile.requestSlots || len(b.requestQueue) == 0 {
		return
	}
	b.requestPumpScheduled = true
	b.sim.scheduleOrdered(after, dstBacklogPumpOrder, "AAP request queue dispatch", b.pumpRequests)
}

func (b *dstAAPBacklog) pumpRequests() {
	b.requestPumpScheduled = false
	for !b.requestPaused && b.activeRequests < b.profile.requestSlots && len(b.requestQueue) > 0 {
		entry := b.requestQueue[0]
		if b.sim.clock.Now().Before(entry.readyAt) {
			b.scheduleRequestPump(entry.readyAt.Sub(b.sim.clock.Now()))
			return
		}
		b.requestQueue = slices.Delete(b.requestQueue, 0, 1)
		b.sim.consumeOwned(entry.request.owner, "queue slot dispatch")
		b.activeRequests++
		b.maxActiveRequests = max(b.maxActiveRequests, b.activeRequests)
		if b.activeRequests > b.profile.requestSlots {
			b.sim.fail("model error: AAP request capacity exceeded active=%d slots=%d", b.activeRequests, b.profile.requestSlots)
		}
		request := entry.request
		request.requestStartedAt = b.sim.clock.Now()
		request.advance(b.sim, dstLaunchProcessing)
		b.sim.record("AAP request sequence=%d call=%d processing owner=%s wait=%s active=%d/%d",
			entry.sequence, request.id, request.owner.apiID, request.requestStartedAt.Sub(entry.queuedAt), b.activeRequests, b.profile.requestSlots)
		service := b.profile.requestService + request.plan.settleAfter
		b.sim.scheduleOwned(request.owner, service, dstBacklogPumpOrder, fmt.Sprintf("commit queued launch call=%d", request.id), func() {
			request.settle(entry.transport)
			b.activeRequests--
			b.sim.record("AAP request sequence=%d call=%d slot released active=%d/%d",
				entry.sequence, request.id, b.activeRequests, b.profile.requestSlots)
			b.scheduleRequestPump(0)
		})
	}
}

func (b *dstAAPBacklog) enqueueExecution(operation *dstOperation) {
	GinkgoHelper()
	b.nextExecutionSequence++
	operation.executionSequence = b.nextExecutionSequence
	entry := &dstQueuedExecution{sequence: b.nextExecutionSequence, queuedAt: b.sim.clock.Now(), operation: operation}
	b.executionQueue = append(b.executionQueue, entry)
	b.maxExecutionDepth = max(b.maxExecutionDepth, len(b.executionQueue))
	b.sim.record("AAP execution sequence=%d job=%d owner=%s queued depth=%d",
		entry.sequence, operation.launch.id, operation.owner.apiID, len(b.executionQueue))
	b.scheduleExecutionPump()
}

func (b *dstAAPBacklog) scheduleExecutionPump() {
	if b.executionPumpScheduled || b.executionPaused || b.activeExecutions >= b.profile.executionSlots || len(b.executionQueue) == 0 {
		return
	}
	b.executionPumpScheduled = true
	b.sim.scheduleOrdered(0, dstBacklogPumpOrder+1, "AAP execution queue dispatch", b.pumpExecutions)
}

func (b *dstAAPBacklog) pumpExecutions() {
	b.executionPumpScheduled = false
	for !b.executionPaused && b.activeExecutions < b.profile.executionSlots && len(b.executionQueue) > 0 {
		entry := b.executionQueue[0]
		b.executionQueue = slices.Delete(b.executionQueue, 0, 1)
		op := entry.operation
		if op.launch.template == dstProvision && !op.canCreate {
			b.sim.record("AAP execution sequence=%d job=%d skipped after cancellation", entry.sequence, op.launch.id)
			continue
		}
		b.sim.consumeOwned(op.owner, "queue slot dispatch")
		b.activeExecutions++
		b.maxActiveExecutions = max(b.maxActiveExecutions, b.activeExecutions)
		if b.activeExecutions > b.profile.executionSlots {
			b.sim.fail("model error: AAP execution capacity exceeded active=%d slots=%d", b.activeExecutions, b.profile.executionSlots)
		}
		op.executionStartedAt = b.sim.clock.Now()
		b.sim.aap.setJobStatus(strconv.Itoa(op.launch.id), "running")
		b.sim.record("AAP execution sequence=%d job=%d owner=%s started wait=%s active=%d/%d",
			entry.sequence, op.launch.id, op.owner.apiID, op.executionStartedAt.Sub(entry.queuedAt), b.activeExecutions, b.profile.executionSlots)
		if op.launch.template == dstProvision {
			b.startProvisionExecution(op)
		} else {
			b.startDeprovisionExecution(op)
		}
	}
}

func (b *dstAAPBacklog) startProvisionExecution(op *dstOperation) {
	duration := b.profile.executionService
	if configured, ok := b.sim.aap.provisionDelays[op.owner]; ok {
		duration = configured
	}
	if b.sim.aap.lateProvision {
		duration = 35 * time.Second
	}
	b.sim.scheduleOwned(op.owner, duration, 0, "AAP execution creates VM resources", func() {
		if !op.canCreate {
			b.finishExecution(op, "canceled before resource effects")
			return
		}
		b.sim.aap.requireCommitted(op)
		if len(op.actor.resources) == 0 {
			b.sim.createResourcesFor(op.actor)
		}
		settle := func() {
			if op.canCreate {
				b.sim.evidence.settled[op.launch.id] = true
				op.canCreate = false
				op.settledAt = b.sim.clock.Now()
				b.sim.aap.setJobStatus(strconv.Itoa(op.launch.id), "successful")
				b.sim.record("provision terminal job=%d owner=%s", op.launch.id, op.owner.apiID)
				b.sim.scheduleOwned(op.owner, 0, 0, "VM ready observation "+op.actor.key.String(), op.actor.reconcile)
			}
			b.finishExecution(op, "provision terminal")
		}
		if b.sim.aap.provisionSettlementLag > 0 {
			b.sim.scheduleOwned(op.owner, b.sim.aap.provisionSettlementLag, 0, "provision settlement lag", settle)
		} else {
			settle()
		}
	})
}

func (b *dstAAPBacklog) startDeprovisionExecution(op *dstOperation) {
	if b.sim.aap.failDeprovision > 0 {
		b.sim.aap.failDeprovision--
		b.sim.scheduleOwned(op.owner, b.profile.deprovisionService, 0, "AAP deprovision fails", func() {
			b.sim.aap.setJobStatus(strconv.Itoa(op.launch.id), "failed")
			b.finishExecution(op, "deprovision failed")
		})
		return
	}
	b.sim.scheduleOwned(op.owner, b.profile.deprovisionService, 0, "AAP deprovision removes resources", func() {
		b.sim.aap.removeOwnedResources(op, b.sim.aap.deletionTargets(op))
		b.sim.aap.setJobStatus(strconv.Itoa(op.launch.id), "successful")
		b.sim.record("deprovision terminal job=%d owner=%s", op.launch.id, op.owner.apiID)
		b.sim.scheduleOwned(op.owner, 0, 0, "VM delete observation "+op.actor.key.String(), op.actor.reconcile)
		b.finishExecution(op, "deprovision terminal")
	})
}

func (b *dstAAPBacklog) finishExecution(op *dstOperation, outcome string) {
	if b.activeExecutions <= 0 {
		b.sim.fail("model error: AAP execution slot released without an active execution job=%d", op.launch.id)
	}
	b.activeExecutions--
	b.sim.record("AAP execution job=%d %s slot released active=%d/%d",
		op.launch.id, outcome, b.activeExecutions, b.profile.executionSlots)
	b.scheduleExecutionPump()
}

func (b *dstAAPBacklog) pauseRequests()   { b.requestPaused = true }
func (b *dstAAPBacklog) pauseExecutions() { b.executionPaused = true }

func (b *dstAAPBacklog) recover(requestSlots, executionSlots int) error {
	if requestSlots <= 0 || executionSlots <= 0 {
		return dstViolationf(dstModelViolation, "AAP backlog recovery requires positive capacity: requests=%d executions=%d", requestSlots, executionSlots)
	}
	if requestSlots < b.activeRequests || executionSlots < b.activeExecutions {
		return dstViolationf(dstModelViolation, "AAP backlog recovery below active work: requests=%d/%d executions=%d/%d", requestSlots, b.activeRequests, executionSlots, b.activeExecutions)
	}
	if err := b.recoverRequests(requestSlots); err != nil {
		return err
	}
	return b.recoverExecutions(executionSlots)
}

func (b *dstAAPBacklog) recoverRequests(slots int) error {
	if slots <= 0 {
		return dstViolationf(dstModelViolation, "AAP request recovery requires positive capacity: requests=%d", slots)
	}
	if slots < b.activeRequests {
		return dstViolationf(dstModelViolation, "AAP request recovery below active work: slots=%d active=%d", slots, b.activeRequests)
	}
	b.profile.requestSlots = slots
	b.requestPaused = false
	b.sim.record("AAP request queue recovered slots=%d", slots)
	b.scheduleRequestPump(0)
	return nil
}

func (b *dstAAPBacklog) recoverExecutions(slots int) error {
	if slots <= 0 {
		return dstViolationf(dstModelViolation, "AAP execution recovery requires positive capacity: executions=%d", slots)
	}
	if slots < b.activeExecutions {
		return dstViolationf(dstModelViolation, "AAP execution recovery below active work: slots=%d active=%d", slots, b.activeExecutions)
	}
	b.profile.executionSlots = slots
	b.executionPaused = false
	b.sim.record("AAP execution queue recovered slots=%d", slots)
	b.scheduleExecutionPump()
	return nil
}

func (b *dstAAPBacklog) diagnostics() string {
	requests := make([]string, 0, len(b.requestQueue))
	for _, entry := range b.requestQueue {
		requests = append(requests, fmt.Sprintf("%d:call=%d owner=%s age=%s", entry.sequence, entry.request.id,
			entry.request.owner.apiID, b.sim.clock.Now().Sub(entry.queuedAt)))
	}
	executions := make([]string, 0, len(b.executionQueue))
	for _, entry := range b.executionQueue {
		executions = append(executions, fmt.Sprintf("%d:job=%d owner=%s", entry.sequence,
			entry.operation.launch.id, entry.operation.owner.apiID))
	}
	return fmt.Sprintf("requests={slots:%d active:%d max:%d paused:%t queue:%v} execution={slots:%d active:%d max:%d paused:%t queue:%v}",
		b.profile.requestSlots, b.activeRequests, b.maxActiveRequests, b.requestPaused, requests,
		b.profile.executionSlots, b.activeExecutions, b.maxActiveExecutions, b.executionPaused, executions)
}

func (b *dstAAPBacklog) checkDrained() error {
	if len(b.requestQueue) != 0 || b.activeRequests != 0 || len(b.executionQueue) != 0 || b.activeExecutions != 0 {
		return dstViolationf(dstModelViolation, "AAP queues drained with pending work: %s", b.diagnostics())
	}
	return nil
}
