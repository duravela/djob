// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func waitingConversation() djob.View {
	now := time.Unix(100, 0).UTC()
	key := ConversationKey(1)
	return djob.View{
		Now: now,
		Run: djob.JobRun{
			Definition: djob.JobDefinition{Input: []byte(`{"operations":["read"],"max_actions":2,"idle_timeout_ns":1000000000}`)},
			Binding:    &djob.JobBinding{}, Step: 1, WaitKey: key, WakeAt: now.Add(time.Second),
		},
		Event: &djob.JobEvent{ID: key, Key: key, Data: []byte(`{"operation":"read"}`)},
	}
}

func TestConversationRejectsInvalidTurns(t *testing.T) {
	for name, change := range map[string]func(*djob.View){
		"missing binding":     func(v *djob.View) { v.Run.Binding = nil },
		"unbounded":           func(v *djob.View) { v.Run.Definition.Input = []byte(`{"operations":["read"],"max_actions":2}`) },
		"missing budget":      func(v *djob.View) { v.Run.Definition.Input = []byte(`{"operations":["read"],"idle_timeout_ns":1000}`) },
		"alternate ID":        func(v *djob.View) { v.Event.ID = "other" },
		"wrong key":           func(v *djob.View) { v.Event.Key = ConversationKey(2) },
		"stale checkpoint":    func(v *djob.View) { v.Run.ActionCount = 1 },
		"unlisted operation":  func(v *djob.View) { v.Event.Data = []byte(`{"operation":"write"}`) },
		"override binding":    func(v *djob.View) { v.Event.Data = []byte(`{"operation":"read","binding":"other"}`) },
		"ambiguous finish":    func(v *djob.View) { v.Event.Data = []byte(`{"finish":true,"operation":"read"}`) },
		"duplicate operation": func(v *djob.View) { v.Event.Data = []byte(`{"operation":"write","operation":"read"}`) },
		"trailing value":      func(v *djob.View) { v.Event.Data = []byte(`{"operation":"read"} {}`) },
	} {
		t.Run(name, func(t *testing.T) {
			v := waitingConversation()
			change(&v)
			if d, err := conversation(v); err == nil || d.Kind != "" {
				t.Fatalf("invalid input produced %+v, %v", d, err)
			}
		})
	}
}

func TestConversationClosesWithoutFurtherIO(t *testing.T) {
	for _, late := range []bool{false, true} {
		v := waitingConversation()
		v.Now = v.Run.WakeAt
		if !late {
			v.Event = nil
		}
		d, err := conversation(v)
		if err != nil || d.Kind != djob.JobComplete || d.Status != djob.JobFailed {
			t.Fatalf("timeout with late signal=%v produced %+v, %v", late, d, err)
		}
	}
	v := waitingConversation()
	v.Event.Data = []byte(`{"finish":true}`)
	if d, err := conversation(v); err != nil || d.Kind != djob.JobComplete || d.Status != djob.JobSucceeded {
		t.Fatalf("early finish produced %+v, %v", d, err)
	}
	for effect, want := range map[djob.EffectStatus]djob.JobStatus{djob.EffectFailed: djob.JobFailed, djob.EffectUnknown: djob.JobUnknown} {
		v := waitingConversation()
		v.Event = nil
		v.Run.WaitKey = ""
		v.Run.ActionCount = 1
		v.Run.PendingAction = &djob.JobAction{Sequence: 1, Status: effect, Error: "driver stopped"}
		if d, err := conversation(v); err != nil || d.Kind != djob.JobComplete || d.Status != want || d.Error != "driver stopped" {
			t.Fatalf("effect %s produced %+v, %v", effect, d, err)
		}
	}
}
