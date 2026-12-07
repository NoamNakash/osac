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
	"errors"
	"fmt"
	"time"

	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

type dstLaunchStage string

const (
	dstLaunchUnsubmitted dstLaunchStage = "never-submitted"
	dstLaunchReceived    dstLaunchStage = "received"
	dstLaunchQueued      dstLaunchStage = "queued"
	dstLaunchProcessing  dstLaunchStage = "processing"
	dstLaunchCommitted   dstLaunchStage = "committed"
	dstLaunchRolledBack  dstLaunchStage = "rolled-back"
)

type dstLaunchReply string

const (
	dstReplySaved     dstLaunchReply = "snapshot"
	dstReplyDelivered dstLaunchReply = "delivered"
	dstReplyLost      dstLaunchReply = "lost"
	dstReplyDropped   dstLaunchReply = "late-dropped"
)

type dstLaunchPlan struct {
	processAfter            time.Duration
	settleAfter             time.Duration
	commitOrder, replyOrder int
	replyAfter              time.Duration
	held                    bool
	rollback                bool
	unsubmitted             bool
	loseReply               bool
	ignoreLabel             bool
}

type dstLaunchRequest struct {
	request             aap.LaunchJobTemplateRequest
	plan                dstLaunchPlan
	id, epoch, jobID    int
	requestSequence     int
	attempt             int32
	owner               dstOwner
	label               string
	issued, deadline    time.Time
	requestQueuedAt     time.Time
	requestStartedAt    time.Time
	stage               dstLaunchStage
	stages              map[dstLaunchStage]time.Time
	reply               dstLaunchReply
	snapshot            dstCallResult
	snapshotAt, replyAt time.Time
}

func (r *dstLaunchRequest) transition(next dstLaunchStage, now time.Time) error {
	valid := (r.stage == "" && (next == dstLaunchReceived || next == dstLaunchUnsubmitted)) ||
		(r.stage == dstLaunchReceived && next == dstLaunchQueued) ||
		(r.stage == dstLaunchQueued && next == dstLaunchProcessing) ||
		(r.stage == dstLaunchProcessing && (next == dstLaunchCommitted || next == dstLaunchRolledBack))
	if !valid {
		return dstViolationf(dstModelViolation, "launch call=%d invalid stage %s -> %s", r.id, r.stage, next)
	}
	if now.Before(r.stages[r.stage]) || now.Before(r.issued) {
		return dstViolationf(dstModelViolation, "launch call=%d stage time moved backwards", r.id)
	}
	if r.stages == nil {
		r.stages = make(map[dstLaunchStage]time.Time)
	}
	r.stage = next
	r.stages[next] = now
	return nil
}

func (r *dstLaunchRequest) saveReply(result dstCallResult, now time.Time) error {
	validCommit := r.stage == dstLaunchCommitted && result.err == nil && result.response != nil && result.response.JobID == r.jobID && r.jobID != 0
	validRollback := r.stage == dstLaunchRolledBack && result.err != nil && result.response == nil
	if (!validCommit && !validRollback) || r.reply != "" || now.Before(r.stages[r.stage]) {
		return dstViolationf(dstModelViolation, "launch call=%d invalid snapshot stage=%s reply=%s", r.id, r.stage, r.reply)
	}
	r.snapshot = result
	r.snapshotAt = now
	r.reply = dstReplySaved
	return nil
}

func (r *dstLaunchRequest) finishReply(outcome dstLaunchReply, now time.Time) error {
	if r.reply != dstReplySaved || now.Before(r.snapshotAt) || (outcome != dstReplyLost && outcome != dstReplyDropped && outcome != dstReplyDelivered) {
		return dstViolationf(dstModelViolation, "launch call=%d invalid reply %s -> %s", r.id, r.reply, outcome)
	}
	r.reply, r.replyAt = outcome, now
	return nil
}

func (r *dstLaunchRequest) canExecute(jobID int) error {
	if r.stage != dstLaunchCommitted || r.jobID == 0 || jobID != r.jobID {
		return dstViolationf(dstModelViolation, "launch call=%d cannot execute before commit or with mismatched job: stage=%s job=%d committedJob=%d", r.id, r.stage, jobID, r.jobID)
	}
	return nil
}

func (a *dstAAP) requireCommitted(op *dstOperation) {
	if request := op.staged; request != nil {
		if err := request.canExecute(op.launch.id); err != nil {
			a.sim.fail("%v", err)
		}
	}
}

func (r *dstLaunchRequest) finished() bool {
	return r.stage == dstLaunchUnsubmitted || (r.reply != "" && r.reply != dstReplySaved)
}

func (r *dstLaunchRequest) advance(s *dstSimulation, stage dstLaunchStage) {
	// Processing and settlement each run in a scheduled event. Receipt and
	// queueing occur inline when the worker reports a newly issued request.
	if stage == dstLaunchReceived || stage == dstLaunchQueued {
		s.consumeOwned(r.owner, "launch "+string(stage))
	}
	if err := r.transition(stage, s.clock.Now()); err != nil {
		s.fail("%v", err)
	}
	if stage != dstLaunchUnsubmitted {
		s.evidence.launches = append(s.evidence.launches, dstLaunchReceipt{
			id: r.id, epoch: r.epoch, attempt: r.attempt,
			label: r.label, owner: r.owner, stage: stage,
		})
	}
	s.record("launch call=%d stage=%s job=%d", r.id, stage, r.jobID)
}

func (r *dstLaunchRequest) issue(t *dstTransport, call *dstCall) {
	s := t.sim
	r.id, r.epoch, r.owner = call.id, call.worker.epoch, call.worker.owner
	r.issued, r.deadline = s.clock.Now(), s.clock.Now().Add(t.deadline)
	instance := s.actorInstance(call.worker.owner)
	if instance == nil {
		s.fail("provider model: launch call=%d missing actor instance owner=%+v", r.id, call.worker.owner)
	}
	if job := dstJob(instance, computeInstanceProvisionTask); job != nil {
		r.attempt = job.Attempt
	} else {
		s.fail("provider model: launch call=%d missing persisted attempt", r.id)
	}
	for label, id := range s.aap.labels {
		if len(r.request.Labels) == 1 && id == r.request.Labels[0] {
			r.label = label
			break
		}
	}
	if r.label == "" {
		s.fail("provider model: launch call=%d missing attempt label", r.id)
	}
	if s.aap.launchRequests == nil {
		s.aap.launchRequests = make(map[int]*dstLaunchRequest)
		s.aap.stagedJobs = make(map[int]*dstLaunchRequest)
	}
	s.aap.launchRequests[r.id] = r
	s.record("launch call=%d epoch=%d attempt=%d label=%s owner=%s uid=%s tenant=%s deadline=%s",
		r.id, r.epoch, r.attempt, r.label, r.owner.apiID, r.owner.uid, r.owner.tenant, r.deadline.Sub(s.start))
	if r.plan.unsubmitted {
		r.advance(s, dstLaunchUnsubmitted)
		return
	}
	r.advance(s, dstLaunchReceived)
	r.advance(s, dstLaunchQueued)
	if !r.plan.held {
		r.release(t, r.plan.processAfter)
	}
}

func (r *dstLaunchRequest) release(t *dstTransport, after time.Duration) {
	s := t.sim
	if s.aap.backlog != nil {
		s.aap.backlog.enqueueRequest(r, t, after)
		return
	}
	s.scheduleOwned(r.owner, after, r.plan.commitOrder, fmt.Sprintf("process launch call=%d", r.id), func() {
		r.advance(s, dstLaunchProcessing)
		s.scheduleOwned(r.owner, r.plan.settleAfter, r.plan.commitOrder, fmt.Sprintf("settle launch call=%d", r.id), func() {
			r.settle(t)
		})
	})
}

func (r *dstLaunchRequest) settle(t *dstTransport) {
	s := t.sim
	if r.stage != dstLaunchProcessing {
		s.fail("provider model: launch call=%d cannot settle stage=%s", r.id, r.stage)
	}
	var result dstCallResult
	if r.plan.rollback {
		r.advance(s, dstLaunchRolledBack)
		result.err = errors.New("modeled authoritative launch rollback")
	} else {
		response, err := s.aap.launch(s.ctx, r.request, r)
		if err != nil || response == nil || response.JobID <= 0 {
			s.fail("provider model: launch call=%d could not commit: %v", r.id, err)
		}
		r.jobID = response.JobID
		r.advance(s, dstLaunchCommitted)
		s.aap.stagedJobs[r.jobID] = r
		if r.plan.ignoreLabel {
			delete(s.aap.jobLabel, r.jobID)
			s.record("control=ignored-label job=%d", r.jobID)
		}
		snapshot := *response
		result.response = &snapshot
	}
	if err := r.saveReply(result, s.clock.Now()); err != nil {
		s.fail("%v", err)
	}
	s.record("launch call=%d reply=%s job=%d", r.id, r.reply, r.jobID)
	s.scheduleOwned(r.owner, r.plan.replyAfter, r.plan.replyOrder, fmt.Sprintf("deliver launch call=%d", r.id), func() {
		r.respond(t)
	})
}

func (r *dstLaunchRequest) respond(t *dstTransport) {
	s := t.sim
	call := t.calls[r.id]
	switch {
	case r.plan.loseReply:
		r.recordReply(s, dstReplyLost)
	case call.clientDone || s.controllerEpoch != r.epoch:
		r.recordReply(s, dstReplyDropped)
	default:
		r.recordReply(s, dstReplyDelivered)
	}
	if r.reply != dstReplyLost {
		if err := t.deliverResponse(call, r.snapshot); err != nil {
			s.fail("%v", err)
		}
	}
}

func (r *dstLaunchRequest) recordReply(s *dstSimulation, outcome dstLaunchReply) {
	if err := r.finishReply(outcome, s.clock.Now()); err != nil {
		s.fail("%v", err)
	}
	s.record("launch call=%d reply=%s job=%d", r.id, r.reply, r.jobID)
}
