package router

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

const maxEventLine = 1 << 20

// ErrStreamCut means the replica stopped before sending [DONE], so whatever
// text arrived is incomplete.
var ErrStreamCut = errors.New("replica ended the stream early")

// Event is one server-sent event. Data is the raw payload to forward; the
// other fields are what we need to measure and collect it.
type Event struct {
	Data         []byte
	Text         string
	FinishReason string
	Usage        *Usage
	HasToken     bool
	Done         bool
}

type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

type chunk struct {
	Choices []struct {
		Delta struct {
			Content          string          `json:"content"`
			Reasoning        string          `json:"reasoning"`
			ReasoningContent string          `json:"reasoning_content"`
			ToolCalls        json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *Usage          `json:"usage"`
	Error json.RawMessage `json:"error"`
}

type Stream struct {
	scanner *bufio.Scanner
	idle    time.Duration
	timer   *time.Timer
	stalled atomic.Bool
	done    bool
	err     error // why it ended, if not with [DONE]
}

// NewStream reads events from body. cancel must unblock a pending read; it is
// called when the server is silent for longer than idle.
func NewStream(body io.Reader, idle time.Duration, cancel context.CancelFunc) *Stream {
	s := &Stream{scanner: bufio.NewScanner(body), idle: idle}
	s.scanner.Buffer(make([]byte, 0, 16<<10), maxEventLine)
	s.timer = time.AfterFunc(idle, func() {
		s.stalled.Store(true)
		cancel() // unblocks the read
	})
	// Only runs while Next is waiting, so a slow client isn't blamed on the replica.
	s.timer.Stop()
	return s
}

// Next returns the next event. The stream ends with an event that has Done
// set; any other ending is an error.
func (s *Stream) Next() (Event, error) {
	ev, err := s.next()
	if err != nil {
		s.err = err
	}
	return ev, err
}

func (s *Stream) next() (Event, error) {
	s.timer.Reset(s.idle)
	defer s.timer.Stop()

	for s.scanner.Scan() {
		data, ok := bytes.CutPrefix(s.scanner.Bytes(), []byte("data:"))
		if !ok {
			continue // blank separators and comments
		}
		data = bytes.TrimSpace(data)
		if bytes.Equal(data, []byte("[DONE]")) {
			s.done = true
			return Event{Data: data, Done: true}, nil
		}

		var c chunk
		if err := json.Unmarshal(data, &c); err != nil {
			return Event{}, fmt.Errorf("decode stream chunk: %w", err)
		}
		if len(c.Error) > 0 && !bytes.Equal(c.Error, []byte("null")) {
			return Event{}, fmt.Errorf("replica reported an error mid stream: %s", truncate(c.Error, 300))
		}

		ev := Event{Data: data, Usage: c.Usage}
		for _, choice := range c.Choices {
			d := choice.Delta
			ev.Text += d.Content
			ev.FinishReason = choice.FinishReason
			if d.Content != "" || d.Reasoning != "" || d.ReasoningContent != "" || len(d.ToolCalls) > 4 { // longer than null or []
				ev.HasToken = true
			}
		}
		return ev, nil
	}

	if s.stalled.Load() {
		return Event{}, fmt.Errorf("%w: silent for %s", ErrStreamCut, s.idle)
	}
	if err := s.scanner.Err(); err != nil {
		return Event{}, fmt.Errorf("%w: %w", ErrStreamCut, err)
	}
	return Event{}, ErrStreamCut
}
