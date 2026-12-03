// Command simengine is a stand-in for one LLM replica, for measuring the
// router without a GPU. It speaks the parts of the OpenAI API the agent and
// router use, and copies two things about real engines that matter for
// routing:
//
//   - Continuous batching. Up to -max-seqs requests generate at once; the
//     rest wait inside the engine, where the router can't see them. Each
//     decode step takes longer the more requests share it.
//
//   - Output lengths nobody knows in advance. Most answers are short, a few
//     are very long, so two requests can differ in cost a hundredfold.
//
//     simengine -port 9001 -model sim
//
// It is a model, not a measurement: the numbers it produces show how
// policies differ, not how fast any GPU is.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type engine struct {
	model     string
	slots     chan struct{}
	active    atomic.Int64
	prefill   time.Duration // per prompt token
	step      time.Duration // one decode step with one sequence
	perSeq    time.Duration // added to a step for each other sequence in it
	shortMean float64
	longMean  float64
	longShare float64
	speed     float64 // below 1 is a slower replica
	seed      uint64
}

func main() {
	port := flag.Int("port", 9001, "port to listen on")
	name := flag.String("model", "sim", "model name it serves")
	maxSeqs := flag.Int("max-seqs", 8, "requests generating at once, like vLLM's max_num_seqs")
	prefill := flag.Duration("prefill", 100*time.Microsecond, "time per prompt token")
	step := flag.Duration("step", 15*time.Millisecond, "decode step time with one sequence")
	perSeq := flag.Duration("per-seq", 2*time.Millisecond, "extra step time per other sequence in the batch")
	short := flag.Float64("short", 60, "mean length of a short answer, in tokens")
	long := flag.Float64("long", 600, "mean length of a long answer, in tokens")
	longShare := flag.Float64("long-share", 0.1, "share of answers that are long")
	speed := flag.Float64("speed", 1, "relative speed; 0.5 is half as fast")
	seed := flag.Uint64("seed", 1, "answer lengths; the same request gets the same length in every run")
	flag.Parse()

	e := &engine{
		model: *name, slots: make(chan struct{}, *maxSeqs),
		prefill: *prefill, step: *step, perSeq: *perSeq,
		shortMean: *short, longMean: *long, longShare: *longShare, speed: *speed, seed: *seed,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", e.models)
	mux.HandleFunc("POST /v1/chat/completions", e.chat)
	addr := fmt.Sprintf("127.0.0.1:%d", *port)
	log.Printf("simengine %s on %s, %d seqs", *name, addr, *maxSeqs)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func (e *engine) models(w http.ResponseWriter, _ *http.Request) {
	json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"id": e.model}}})
}

// length draws an answer length: exponential around the short or the long
// mean, so most are short and a few run long. The bench starts each prompt
// with "<run>-<request number>"; drawing from that number gives request n
// the same length in every run, so runs differ only in what is measured.
func (e *engine) length(prompt string, maxTokens int) int {
	rng := rand.New(rand.NewPCG(e.seed, rand.Uint64()))
	if head, _, ok := strings.Cut(prompt, " "); ok {
		if _, num, ok := strings.Cut(head, "-"); ok {
			if n, err := strconv.ParseUint(num, 10, 64); err == nil {
				rng = rand.New(rand.NewPCG(e.seed, n))
			}
		}
	}
	mean := e.shortMean
	if rng.Float64() < e.longShare {
		mean = e.longMean
	}
	n := int(math.Ceil(rng.ExpFloat64() * mean))
	return max(1, min(n, maxTokens))
}

func (e *engine) chat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model     string `json:"model"`
		MaxTokens int    `json:"max_tokens"`
		Stream    bool   `json:"stream"`
		Messages  []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != e.model {
		http.Error(w, `{"error":{"message":"bad request or unknown model"}}`, http.StatusBadRequest)
		return
	}
	if req.MaxTokens <= 0 {
		req.MaxTokens = 256
	}
	promptTokens, prompt := 0, ""
	for _, m := range req.Messages {
		promptTokens += len(m.Content) / 4
		prompt = m.Content
	}

	// Wait for a place in the batch, as vLLM's scheduler would.
	select {
	case e.slots <- struct{}{}:
	case <-r.Context().Done():
		return
	}
	defer func() { <-e.slots }()
	e.active.Add(1)
	defer e.active.Add(-1)

	scale := func(d time.Duration) time.Duration { return time.Duration(float64(d) / e.speed) }
	sleep := func(d time.Duration) bool {
		t := time.NewTimer(scale(d))
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-r.Context().Done():
			return false
		}
	}

	if !sleep(time.Duration(promptTokens) * e.prefill) {
		return
	}
	n := e.length(prompt, req.MaxTokens)
	if !req.Stream {
		for range n {
			if !sleep(e.step + time.Duration(e.active.Load()-1)*e.perSeq) {
				return
			}
		}
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"role": "assistant", "content": "ok"}, "finish_reason": "stop"}},
			"usage":   map[string]int{"prompt_tokens": promptTokens, "completion_tokens": n},
		})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	flusher := w.(http.Flusher)
	for i := range n {
		if i > 0 && !sleep(e.step+time.Duration(e.active.Load()-1)*e.perSeq) {
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\" w\"}}]}\n\n")
		flusher.Flush()
	}
	fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d}}\n\ndata: [DONE]\n\n", promptTokens, n)
	flusher.Flush()
}
