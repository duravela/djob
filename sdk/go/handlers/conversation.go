// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/duravela/djob/sdk/go"
)

// ConversationInput is pinned in the definition. Only the binding and driver
// determine how the allowed semantic operations reach the external system.
type ConversationInput struct {
	Operations  []string      `json:"operations"`
	MaxActions  uint64        `json:"max_actions"`
	IdleTimeout time.Duration `json:"idle_timeout_ns"`
}

// ConversationCommand either requests one operation or ends the conversation
// without another effect. Input is opaque to the handler.
type ConversationCommand struct {
	Operation string `json:"operation,omitempty"`
	Input     []byte `json:"input,omitempty"`
	Finish    bool   `json:"finish,omitempty"`
}

// ConversationKey is both the signal key and the run-scoped event ID. Turns
// start at one. Two different commands for the same turn conflict in the inbox.
func ConversationKey(turn uint64) string {
	return "conversation/1/" + strconv.FormatUint(turn, 10)
}

func validOperation(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 256 && utf8.ValidString(name)
}

// Validate checks the command shape. The handler also checks the pinned list.
func (c ConversationCommand) Validate() error {
	if c.Finish {
		if c.Operation != "" || len(c.Input) != 0 {
			return fmt.Errorf("finish cannot include an operation or input")
		}
	} else if !validOperation(c.Operation) {
		return fmt.Errorf("conversation requires a valid operation")
	}
	return nil
}

// Decode each field at most once. The default struct decoder also accepts
// case-insensitive aliases and silently lets a later operation replace one.
func decodeConversation(data []byte, fields map[string]any) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	if start, err := d.Token(); !utf8.Valid(data) || err != nil || start != json.Delim('{') {
		return false
	}
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		if err != nil || !ok || fields[key] == nil || d.Decode(fields[key]) != nil {
			return false
		}
		delete(fields, key)
	}
	end, err := d.Token()
	return err == nil && end == json.Delim('}') && d.Decode(new(any)) == io.EOF
}

// The existing action sequence is the reply index. An accepted operation
// consumes its event and authorizes exactly that sequence in one AdvanceJob.
// No separate counter or copy of the action history is needed in Run.State.
func conversation(v djob.View) (djob.Decision, error) {
	var cfg ConversationInput
	run := v.Run
	valid := decodeConversation(run.Definition.Input, map[string]any{
		"operations": &cfg.Operations, "max_actions": &cfg.MaxActions, "idle_timeout_ns": &cfg.IdleTimeout,
	})
	if run.Binding == nil || !valid || len(cfg.Operations) == 0 || cfg.MaxActions == 0 || cfg.IdleTimeout <= 0 {
		return djob.Decision{}, fmt.Errorf("conversation requires a binding, operations, positive max_actions and idle_timeout_ns")
	}
	for _, op := range cfg.Operations {
		if !validOperation(op) {
			return djob.Decision{}, fmt.Errorf("invalid conversation operation")
		}
	}

	if a := run.PendingAction; a != nil {
		if a.Sequence != run.ActionCount || a.Sequence == 0 || a.Sequence > cfg.MaxActions || run.WaitKey != "" || v.Event != nil {
			return djob.Decision{}, fmt.Errorf("invalid conversation action checkpoint")
		}
		switch a.Status {
		case djob.EffectUnknown:
			return djob.Decision{Kind: djob.JobComplete, Status: djob.JobUnknown, Error: a.Error}, nil
		case djob.EffectFailed:
			return djob.Decision{Kind: djob.JobComplete, Status: djob.JobFailed, Result: a.Result, Error: a.Error}, nil
		case djob.EffectSucceeded:
			if a.Sequence == cfg.MaxActions {
				return djob.Decision{Kind: djob.JobComplete, Status: djob.JobSucceeded, Result: a.Result}, nil
			}
		default:
			return djob.Decision{}, fmt.Errorf("conversation action has no durable result")
		}
	} else if run.Step != 0 {
		key := ConversationKey(run.ActionCount + 1)
		if run.ActionCount >= cfg.MaxActions || run.WaitKey != key || run.WakeAt.IsZero() {
			return djob.Decision{}, fmt.Errorf("invalid conversation wait checkpoint")
		}
		// Event.At is supplied by the caller. Check the worker's explicit
		// decision time even if a signal raced the wake-up.
		if !v.Now.Before(run.WakeAt) {
			return djob.Decision{Kind: djob.JobComplete, Status: djob.JobFailed, Error: "conversation idle timeout"}, nil
		}
		if v.Event == nil || v.Event.ID != key || v.Event.Key != key {
			return djob.Decision{}, fmt.Errorf("event does not identify the expected conversation turn")
		}
		var cmd ConversationCommand
		valid := decodeConversation(v.Event.Data, map[string]any{
			"operation": &cmd.Operation, "input": &cmd.Input, "finish": &cmd.Finish,
		})
		if !valid || cmd.Validate() != nil {
			return djob.Decision{}, fmt.Errorf("invalid conversation command")
		}
		if cmd.Finish {
			return djob.Decision{Kind: djob.JobComplete, Status: djob.JobSucceeded}, nil
		}
		if !slices.Contains(cfg.Operations, cmd.Operation) {
			return djob.Decision{}, fmt.Errorf("operation is not allowed by the conversation definition")
		}
		return djob.Decision{Kind: djob.JobDoAction, Operation: cmd.Operation, Input: cmd.Input}, nil
	}
	return djob.Decision{Kind: djob.JobWait, WaitKey: ConversationKey(run.ActionCount + 1), WaitFor: cfg.IdleTimeout}, nil
}
