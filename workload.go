// Package sluice simulates bounded continuous batching and page allocation.
package sluice

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

const (
	MaxJSONBytes = 2 << 20
	MaxRequests  = 1024
)

type Policy string

const (
	FIFO  Policy = "fifo"
	Aging Policy = "aging"
)

type Config struct {
	PageTokens    int `json:"page_tokens"`
	Pages         int `json:"pages"`
	StepTokens    int `json:"step_tokens"`
	PrefillChunk  int `json:"prefill_chunk"`
	MaxActive     int `json:"max_active"`
	QueueCapacity int `json:"queue_capacity"`
	AgingInterval int `json:"aging_interval"`
	TickLimit     int `json:"tick_limit"`
	EventLimit    int `json:"event_limit"`
}

type Request struct {
	ID       string `json:"id"`
	Arrival  int    `json:"arrival"`
	Priority int    `json:"priority"`
	Prompt   int    `json:"prompt"`
	Decode   int    `json:"decode"`
	Cancel   *int   `json:"cancel,omitempty"`
}

type Workload struct {
	Version  int       `json:"version"`
	Config   Config    `json:"config"`
	Requests []Request `json:"requests"`
}

func ReadWorkload(r io.Reader) (Workload, error) {
	var input Workload
	raw, err := io.ReadAll(io.LimitReader(r, MaxJSONBytes+1))
	if err != nil {
		return input, err
	}
	if len(raw) > MaxJSONBytes || !utf8.Valid(raw) {
		return input, errors.New("workload must be UTF-8 and at most 2 MiB")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&input); err != nil {
		return input, err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return input, errors.New("expected exactly one workload object")
	}
	return input, input.Validate()
}

func (w Workload) Validate() error {
	if w.Version != 1 || len(w.Requests) == 0 || len(w.Requests) > MaxRequests {
		return errors.New("expected workload version 1 with 1 to 1024 requests")
	}
	c := w.Config
	if c.PageTokens < 1 || c.PageTokens > 256 || c.Pages < 1 || c.Pages > 2048 {
		return errors.New("page_tokens must be 1..256 and pages 1..2048")
	}
	if c.StepTokens < 1 || c.StepTokens > 4096 || c.PrefillChunk < 1 || c.PrefillChunk > c.StepTokens {
		return errors.New("step_tokens must be 1..4096 and prefill_chunk 1..step_tokens")
	}
	if c.MaxActive < 1 || c.MaxActive > 32 || c.QueueCapacity < 0 || c.QueueCapacity > MaxRequests {
		return errors.New("max_active must be 1..32 and queue_capacity 0..1024")
	}
	if c.TickLimit < 1 || c.TickLimit > 8192 || c.AgingInterval < 1 || c.AgingInterval > 8192 ||
		c.EventLimit < 1 || c.EventLimit > 65536 {
		return errors.New("tick_limit and aging_interval must be 1..8192, event_limit 1..65536")
	}
	seen := make(map[string]struct{}, len(w.Requests))
	for _, r := range w.Requests {
		if !safeID(r.ID) {
			return errors.New("request ID must contain 1..64 ASCII letters, digits, dots, underscores or hyphens")
		}
		if _, exists := seen[r.ID]; exists {
			return fmt.Errorf("duplicate request ID %q", r.ID)
		}
		seen[r.ID] = struct{}{}
		if r.Arrival < 0 || r.Arrival >= c.TickLimit || r.Priority < 0 || r.Priority > 7 ||
			r.Prompt < 0 || r.Prompt > 524288 || r.Decode < 1 || r.Decode > 524288 {
			return fmt.Errorf("request %q has an out-of-range arrival, priority or token count", r.ID)
		}
		if r.Cancel != nil && (*r.Cancel < r.Arrival || *r.Cancel >= c.TickLimit) {
			return fmt.Errorf("request %q has a cancellation outside its replay window", r.ID)
		}
	}
	return nil
}

func safeID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, ch := range id {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' ||
			ch == '.' || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}
