// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
)

// Handle addresses one persistent run, independently of its handler or worker.
// Save the tenant and ID, then Attach with a new authenticated client to recover
// it. A handle holds no lease, session, cached status or background goroutine.
type Handle struct {
	client *Client
	runID  string
}

func (h *Handle) ID() string { return h.runID }

// Launch starts any provisioned handler at the given revision. Use Start when
// the definition must be conversation/1. No replica read is required to launch.
func (c *Client) Launch(ctx context.Context, req Request, runID, definitionID string, revision uint64) (*Handle, error) {
	if !validID(runID) || !validID(definitionID) || revision == 0 {
		return nil, fmt.Errorf("run ID, definition ID and revision are required")
	}
	err := c.mutate(ctx, req, reference{Kind: "RUN", Tenant: c.tenant, ID: runID}, "launch", map[string]any{
		"run_id": runID, "definition_id": definitionID, "definition_revision": strconv.FormatUint(revision, 10),
	})
	if err != nil {
		return nil, err
	}
	return &Handle{client: c, runID: runID}, nil
}

// Attach checks reader access and the run identity. A missing record may mean
// replica lag or purge. It never implicitly launches another job.
func (c *Client) Attach(ctx context.Context, runID string) (*Handle, error) {
	if !validID(runID) {
		return nil, fmt.Errorf("invalid run ID")
	}
	h := &Handle{client: c, runID: runID}
	if _, err := h.Status(ctx); err != nil {
		return nil, err
	}
	return h, nil
}

// Signal acknowledges durable delivery to the run's inbox, including before
// a matching wait. Reuse the event ID only with identical key and data.
func (h *Handle) Signal(ctx context.Context, req Request, id, key string, data []byte) error {
	if !validID(key) {
		return fmt.Errorf("invalid signal key")
	}
	return h.client.mutate(ctx, req, reference{Kind: "EVENT", Tenant: h.client.tenant, RunID: h.runID, ID: id}, "signal", map[string]any{
		"run_id": h.runID, "event_id": id, "key": key, "data": data,
	})
}

// Cancel requests job cancellation. Cancelling an Await context has no such effect.
func (h *Handle) Cancel(ctx context.Context, req Request, reason string) error {
	return h.client.Cancel(ctx, req, h.runID, reason)
}

// Snapshot describes one replica read. Status omits State and Result. Inspect
// and Await include these bytes, subject to the Jobs API response size limit.
type Snapshot struct {
	Run
	Summary               bool      `json:"summary"`
	Step                  uint64    `json:"step,string"`
	State                 []byte    `json:"state"`
	Result                []byte    `json:"result"`
	WaitKey               string    `json:"wait_key"`
	AttemptID             string    `json:"attempt_id"`
	AttemptCount          uint64    `json:"attempt_count,string"`
	PendingActionSequence uint64    `json:"pending_action_sequence,string"`
	CreatedAt             time.Time `json:"created_at"`
	LastTransition        time.Time `json:"last_transition"`
}

// Status reads a lightweight summary for any handler.
func (h *Handle) Status(ctx context.Context) (Snapshot, error) { return h.snapshot(ctx, "get", true) }

// Inspect includes the handler checkpoint and result.
func (h *Handle) Inspect(ctx context.Context) (Snapshot, error) { return h.snapshot(ctx, "get", false) }

func (h *Handle) snapshot(ctx context.Context, path string, summary bool) (Snapshot, error) {
	ref := reference{Kind: "RUN", Tenant: h.client.tenant, ID: h.runID}
	var out struct {
		Reference reference `json:"reference"`
		Run       Snapshot  `json:"run"`
	}
	if err := h.client.post(ctx, path, map[string]any{"reference": ref, "summary": summary}, &out); err != nil {
		return Snapshot{}, err
	}
	r := out.Run
	if out.Reference != ref || r.ID != h.runID || r.Status == "" || r.Summary != summary || !validID(r.Definition.ID) || r.Definition.Revision == 0 {
		return Snapshot{}, fmt.Errorf("run does not match request")
	}
	if r.Definition.isConversation() && r.Status == djob.JobWaiting && !r.CancelRequested && r.WaitKey == handlers.ConversationKey(r.ActionCount+1) {
		r.NextTurn = r.ActionCount + 1
	}
	return r, nil
}

// Await returns the full terminal snapshot, including failed, cancelled and
// unknown outcomes. Check Status before using Result. Errors stop the wait
// without mutating the job. Callers should supply a context with a deadline.
func (h *Handle) Await(ctx context.Context) (Snapshot, error) {
	return h.await(ctx, "get")
}

// Outcome contains the terminal result without the input, checkpoint or driver
// configuration. Unknown still requires reconciliation.
type Outcome struct {
	ID         string
	Definition Definition
	Status     djob.JobStatus
	Step       uint64
	Result     []byte
	Error      string
}

// AwaitResult waits for termination and reads only the outcome. Use it
// when the combined record could exceed the Jobs API response limit. Check
// Status before consuming Result. Cancelling ctx only stops the wait.
func (h *Handle) AwaitResult(ctx context.Context) (Outcome, error) {
	s, err := h.await(ctx, "result")
	if err != nil {
		return Outcome{}, err
	}
	return Outcome{ID: s.ID, Definition: s.Definition, Status: s.Status, Step: s.Step, Result: s.Result, Error: s.Error}, nil
}

// Only these summary fields are needed to decide whether to fetch a result.
func (h *Handle) waitSummary(ctx context.Context, o *Observation) (Snapshot, error) {
	if o == nil {
		return h.Status(ctx)
	}
	return Snapshot{Run: Run{ID: o.RunID, Status: o.Status, Definition: o.Definition, ActionCount: o.ActionCount}, Step: o.Step, Summary: true}, nil
}

func (h *Handle) await(ctx context.Context, path string) (Snapshot, error) {
	var minStep uint64
	var pinned Definition
	return waitUntil(ctx, h, func(o *Observation) (Snapshot, bool, error) {
		s, err := h.waitSummary(ctx, o)
		if err != nil {
			return Snapshot{}, false, err
		}
		if pinned.ID == "" {
			pinned = s.Definition
		} else if pinned != s.Definition {
			return Snapshot{}, false, fmt.Errorf("run definition changed while waiting")
		}
		minStep = max(minStep, s.Step)
		if !s.Status.Terminal() {
			return Snapshot{}, false, nil
		}
		// Resolution advances the step. A lagging replica can still report
		// the earlier terminal unknown, even across consecutive polls.
		s, err = h.snapshot(ctx, path, false)
		if err != nil {
			return Snapshot{}, false, err
		}
		if s.Definition != pinned {
			return Snapshot{}, false, fmt.Errorf("outcome does not match pinned definition")
		}
		return s, s.Status.Terminal() && s.Step >= minStep, nil
	})
}

// ErrNoReply means a terminal run never authorized the requested action.
var ErrNoReply = errors.New("job ended before the requested action")

// AwaitReply waits for the recorded outcome of one action. Unknown is an
// outcome requiring reconciliation. The run can still be active on return.
func (h *Handle) AwaitReply(ctx context.Context, turn uint64) (Reply, error) {
	if turn == 0 {
		return Reply{}, fmt.Errorf("positive action sequence required")
	}
	return waitUntil(ctx, h, func(o *Observation) (Reply, bool, error) {
		s, err := h.waitSummary(ctx, o)
		if err != nil {
			return Reply{}, false, err
		}
		if s.ActionCount < turn {
			if s.Status.Terminal() {
				return Reply{}, false, ErrNoReply
			}
			return Reply{}, false, nil
		}
		if o != nil && o.ActionCount == turn && o.PendingActionStatus == djob.EffectAuthorized {
			return Reply{}, false, nil
		}
		r, err := h.client.Reply(ctx, h.runID, turn)
		if err != nil {
			return Reply{}, false, err
		}
		switch r.Status {
		case djob.EffectAuthorized:
			return Reply{}, false, nil
		case djob.EffectSucceeded, djob.EffectFailed, djob.EffectUnknown:
			return r, true, nil
		default:
			return Reply{}, false, fmt.Errorf("invalid action status %q", r.Status)
		}
	})
}

// HistoryKind selects a Jobs v1 index. Only actions are sequence ordered.
type HistoryKind string

const (
	Actions  HistoryKind = "ACTION"
	Events   HistoryKind = "EVENT"
	Attempts HistoryKind = "ATTEMPT"
)

type Action struct {
	Reply
	AttemptID    string    `json:"attempt_id"`
	AuthorizedAt time.Time `json:"authorized_at"`
	FinishedAt   time.Time `json:"finished_at"`
}

type Event struct {
	RunID      string    `json:"run_id"`
	ID         string    `json:"id"`
	Key        string    `json:"key"`
	Data       []byte    `json:"data"`
	At         time.Time `json:"at"`
	ConsumedAt time.Time `json:"consumed_at"`
}

type Attempt struct {
	RunID      string         `json:"run_id"`
	ID         string         `json:"id"`
	Number     uint64         `json:"number,string"`
	OwnerID    string         `json:"owner_id"`
	Status     djob.JobStatus `json:"status"`
	StartedAt  time.Time      `json:"started_at"`
	FinishedAt time.Time      `json:"finished_at"`
}

// HistoryRecord carries exactly the selected history kind.
type HistoryRecord struct {
	Action  *Action  `json:"action"`
	Event   *Event   `json:"event"`
	Attempt *Attempt `json:"attempt"`
}

type HistoryPage struct {
	Records       []HistoryRecord
	NextPageToken string
}

// History returns one bounded page from the selected index. Start with an
// empty token and pass each opaque token back unchanged for the same query.
// A page is a replica read, with no snapshot across pages.
func (h *Handle) History(ctx context.Context, kind HistoryKind, size uint32, token string) (HistoryPage, error) {
	if (kind != Actions && kind != Events && kind != Attempts) || size == 0 || size > 32 || len(token) > 4096 {
		return HistoryPage{}, fmt.Errorf("expected action, event or attempt history with a page size of 1–32 and a valid token")
	}
	var out struct {
		Records []struct {
			Reference reference `json:"reference"`
			HistoryRecord
		} `json:"records"`
		Next string `json:"next_page_token"`
	}
	q := map[string]any{"kind": kind, "run_id": h.runID, "tenant_id": h.client.tenant, "page_size": size, "page_token": token}
	if err := h.client.post(ctx, "list", q, &out); err != nil {
		return HistoryPage{}, err
	}
	if len(out.Records) > int(size) || len(out.Next) > 4096 || (out.Next != "" && (out.Next == token || len(out.Records) == 0)) {
		return HistoryPage{}, fmt.Errorf("invalid history page")
	}
	page := HistoryPage{NextPageToken: out.Next}
	for _, row := range out.Records {
		want := reference{Kind: string(kind), Tenant: h.client.tenant, RunID: h.runID}
		a, e, t := row.Action, row.Event, row.Attempt
		switch {
		case kind == Actions && a != nil && e == nil && t == nil && a.RunID == h.runID && a.Turn != 0 && a.Status != "":
			want.Sequence = a.Turn
		case kind == Events && e != nil && a == nil && t == nil && e.RunID == h.runID && validID(e.ID):
			want.ID = e.ID
		case kind == Attempts && t != nil && a == nil && e == nil && t.RunID == h.runID && validID(t.ID):
			want.ID = t.ID
		default:
			return HistoryPage{}, fmt.Errorf("unexpected history record")
		}
		if row.Reference != want {
			return HistoryPage{}, fmt.Errorf("history reference does not match request")
		}
		page.Records = append(page.Records, row.HistoryRecord)
	}
	return page, nil
}
