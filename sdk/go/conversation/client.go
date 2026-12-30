// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

// Package conversation provides handles to durable jobs and typed commands for
// conversation/1 through the Jobs v1 JSON API. Reconnect by tenant and run ID.
package conversation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
)

// Request is the durable identity of a mutation. Persist both fields and
// reuse them with identical arguments when an acknowledgement is lost.
type Request struct {
	ID string    `json:"request_id"`
	At time.Time `json:"at"`
}

// Definition identifies the immutable handler contract pinned at launch.
type Definition struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision,string"`
	Handler  string `json:"handler"`
	Version  string `json:"handler_version"`
}

func (d Definition) isConversation() bool {
	return d.Handler == "conversation" && d.Version == "1"
}

// Run is a summary. NextTurn is nonzero only while waiting for a command.
// Reads reflect a local replica and may lag a mutation acknowledgement.
type Run struct {
	Definition      Definition     `json:"definition"`
	ID              string         `json:"id"`
	Status          djob.JobStatus `json:"status"`
	ActionCount     uint64         `json:"action_count,string"`
	CancelRequested bool           `json:"cancel_requested"`
	Error           string         `json:"error"`
	WakeAt          time.Time      `json:"wake_at"`
	NextTurn        uint64         `json:"-"`
}

// Reply is the durable action record for a turn. Authorized is pending.
// Unknown requires reconciliation even if the caller can still reach the device.
type Reply struct {
	RunID     string            `json:"run_id"`
	Turn      uint64            `json:"sequence,string"`
	Operation string            `json:"operation"`
	Input     []byte            `json:"input"`
	Status    djob.EffectStatus `json:"status"`
	Result    []byte            `json:"result"`
	Error     string            `json:"error"`
}

// APIError preserves the HTTP status, including 409 for conflicting commands.
type APIError struct {
	StatusCode int
	Message    string `json:"message"`
	// RetryAfter reports a positive Retry-After delay in seconds from a 429
	// response. Zero means no usable ingress hint. The client never retries
	// an error automatically. Keep the original request identity and payload.
	RetryAfter time.Duration `json:"-"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("djob: HTTP %d: %s", e.StatusCode, e.Message)
}

// Client uses the configured tenant for all requests. Use IDs of runs started
// with Start or verified with Status when sending commands or reading replies.
type Client struct {
	base, tenant, token string
	http                *http.Client
	resumableWaits      bool
}

// NewClient binds a client to a tenant and HTTPS endpoint. Supply a client
// with the deployment's trust roots or nil for the default transport.
func NewClient(endpoint, tenant, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("expected an HTTPS controller URL without credentials, query or fragment")
	}
	if !validID(tenant) || strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("tenant and bearer token are required")
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	// Never redirect a bearer token or a mutation to a different endpoint.
	h := *httpClient
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{base: strings.TrimRight(endpoint, "/") + "/api/jobs/v1/", tenant: tenant, token: token, http: &h}, nil
}

func validID(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 256 && utf8.ValidString(s)
}

type reference struct {
	Kind     string `json:"kind"`
	Tenant   string `json:"tenant_id"`
	ID       string `json:"id,omitempty"`
	RunID    string `json:"run_id,omitempty"`
	Sequence uint64 `json:"sequence,string,omitempty"`
}

// Start launches the specified revision of a provisioned conversation definition.
func (c *Client) Start(ctx context.Context, req Request, runID, definitionID string, revision uint64) error {
	if !validID(runID) || !validID(definitionID) || revision == 0 {
		return fmt.Errorf("run ID, definition ID and revision are required")
	}
	// A generic launch could immediately execute another handler. Verify the
	// contract before submitting. Launch rechecks the revision at commit.
	ref := reference{Kind: "DEFINITION", Tenant: c.tenant, ID: definitionID}
	var out struct {
		Reference  reference  `json:"reference"`
		Definition Definition `json:"definition"`
	}
	err := c.post(ctx, "get", map[string]any{"reference": ref}, &out)
	var apiErr *APIError
	if err != nil && (!errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound) {
		return err
	}
	if err == nil && (out.Reference != ref || out.Definition.ID != definitionID) {
		return fmt.Errorf("definition does not match request")
	}
	if err != nil || out.Definition.Revision != revision {
		// On a lost acknowledgement the definition may already have changed
		// or retired. The run still pins the original contract.
		run, readErr := c.Status(ctx, runID)
		if readErr != nil {
			return fmt.Errorf("cannot verify original conversation definition: %w", readErr)
		}
		out.Definition = run.Definition
	}
	if !out.Definition.isConversation() || out.Definition.Revision != revision || out.Definition.ID != definitionID {
		return fmt.Errorf("expected a conversation/1 definition at the requested revision")
	}
	_, err = c.Launch(ctx, req, runID, definitionID, revision)
	return err
}

// Send acknowledges inbox acceptance only. A matching turn may already be
// queued before the worker reaches its wait. Never advance the turn on timeout.
func (c *Client) Send(ctx context.Context, req Request, runID string, turn uint64, command handlers.ConversationCommand) error {
	if turn == 0 || !validID(runID) {
		return fmt.Errorf("run ID and positive turn are required")
	}
	if err := command.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	key := handlers.ConversationKey(turn)
	// Callback credentials can signal without reader access for Attach.
	h := &Handle{client: c, runID: runID}
	return h.Signal(ctx, req, key, key, data)
}

// Cancel records cancellation intent. Check Status and any outstanding Reply
// to distinguish cancellation from a completed or uncertain effect.
func (c *Client) Cancel(ctx context.Context, req Request, runID, reason string) error {
	if !utf8.ValidString(reason) {
		return fmt.Errorf("invalid cancellation reason")
	}
	return c.mutate(ctx, req, reference{Kind: "RUN", Tenant: c.tenant, ID: runID}, "cancel", map[string]string{
		"run_id": runID, "reason": reason,
	})
}

func (c *Client) mutate(ctx context.Context, req Request, ref reference, op string, body any) error {
	if !validID(ref.ID) || !validID(req.ID) || len(req.ID) > 240 || req.At.IsZero() {
		return fmt.Errorf("valid run ID, request ID and timestamp are required")
	}
	req.At = req.At.UTC()
	var ack struct {
		ID        string    `json:"request_id"`
		Reference reference `json:"reference"`
	}
	if err := c.post(ctx, "mutate", map[string]any{"command": req, "tenant_id": c.tenant, op: body}, &ack); err != nil {
		return err
	}
	if ack.ID != req.ID || ack.Reference != ref {
		return fmt.Errorf("djob acknowledgement does not match request")
	}
	return nil
}

// Status reads a run summary without downloading binding configuration or results.
func (c *Client) Status(ctx context.Context, runID string) (Run, error) {
	if !validID(runID) {
		return Run{}, fmt.Errorf("invalid run ID")
	}
	ref := reference{Kind: "RUN", Tenant: c.tenant, ID: runID}
	var out struct {
		Reference reference `json:"reference"`
		Run       struct {
			Run
			WaitKey string `json:"wait_key"`
		} `json:"run"`
	}
	if err := c.post(ctx, "get", map[string]any{"reference": ref, "summary": true}, &out); err != nil {
		return Run{}, err
	}
	r := out.Run
	if out.Reference != ref || r.ID != runID || !r.Definition.isConversation() || r.Status == "" {
		return Run{}, fmt.Errorf("expected the requested conversation/1 run")
	}
	if r.Status == djob.JobWaiting && !r.CancelRequested && r.WaitKey == handlers.ConversationKey(r.ActionCount+1) {
		r.NextTurn = r.ActionCount + 1
	}
	return r.Run, nil
}

// Reply retrieves an action by its one-based turn. HTTP 404 means this replica
// has no such record. Check Status for termination without an action or purge.
func (c *Client) Reply(ctx context.Context, runID string, turn uint64) (Reply, error) {
	if !validID(runID) || turn == 0 {
		return Reply{}, fmt.Errorf("run ID and positive turn are required")
	}
	ref := reference{Kind: "ACTION", Tenant: c.tenant, RunID: runID, Sequence: turn}
	var out struct {
		Reference reference `json:"reference"`
		Action    Reply     `json:"action"`
	}
	if err := c.post(ctx, "get", map[string]any{"reference": ref}, &out); err != nil {
		return Reply{}, err
	}
	if out.Reference != ref || out.Action.RunID != runID || out.Action.Turn != turn || out.Action.Status == "" {
		return Reply{}, fmt.Errorf("action does not match requested turn")
	}
	return out.Action, nil
}

func (c *Client) post(ctx context.Context, method string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	if len(data) > 128<<10 {
		return fmt.Errorf("Jobs API request exceeds 128 KiB")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+method, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// The API budgets 3 MiB of protobuf per record. Allow for JSON escaping.
	const maxResponse = 6 << 20
	data, err = io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponse {
		return fmt.Errorf("Jobs API response exceeds size limit")
	}
	if resp.StatusCode != http.StatusOK {
		var apiErr APIError
		_ = json.Unmarshal(data, &apiErr)
		apiErr.StatusCode = resp.StatusCode
		// djob sends delay-seconds for temporary ingress refusals. Durable
		// quota refusals also use 429, without this header.
		if hints := resp.Header.Values("Retry-After"); resp.StatusCode == http.StatusTooManyRequests && len(hints) == 1 {
			seconds, err := strconv.ParseUint(hints[0], 10, 64)
			if err == nil && seconds <= uint64((1<<63-1)/time.Second) {
				apiErr.RetryAfter = time.Duration(seconds) * time.Second
			}
		}
		return &apiErr
	}
	return json.Unmarshal(data, out)
}
