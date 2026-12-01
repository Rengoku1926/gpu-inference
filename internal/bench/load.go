package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/router"
)

type Target struct {
	URL       string // base URL without /v1
	Model     string
	MaxTokens int
	IgnoreEOS bool // vLLM: always generate MaxTokens
	Timeout   time.Duration
	Headers   map[string]string
	Seed      uint64
}

type Client struct {
	target Target
	http   *http.Client
	nonce  atomic.Uint64
	run    int64
}

func NewClient(t Target) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns, tr.MaxIdleConnsPerHost = 0, 4096 // never wait for a connection
	tr.DisableCompression = true
	return &Client{target: t, http: &http.Client{Transport: tr}, run: time.Now().UnixNano()}
}

var words = strings.Fields("river stone window paper garden winter signal copper harbor candle forest engine mirror valley silver thread market summer bridge planet")

// prompt is about n tokens of filler. It starts with a nonce, so the server's
// prefix cache can't skip the prefill we want to measure.
func (c *Client) prompt(n int) string {
	id := c.nonce.Add(1)
	rng := rand.New(rand.NewPCG(c.target.Seed, id))
	var b strings.Builder
	fmt.Fprintf(&b, "%d-%d", c.run, id)
	for range n {
		b.WriteByte(' ')
		b.WriteString(words[rng.IntN(len(words))])
	}
	b.WriteString("\nWrite a very long story using these words.")
	return b.String()
}

// do sends one request. start is the zero point for every time in the sample.
func (c *Client) do(ctx context.Context, start time.Time, scheduled time.Duration, promptTokens int) (s Sample) {
	prompt := c.prompt(promptTokens)
	s.Scheduled = scheduled
	s.Sent = time.Since(start)
	defer func() { s.End = time.Since(start) }()

	ctx, cancel := context.WithTimeout(ctx, c.target.Timeout)
	defer cancel()

	body := map[string]any{
		"model":          c.target.Model,
		"messages":       []map[string]string{{"role": "user", "content": prompt}},
		"max_tokens":     c.target.MaxTokens,
		"temperature":    0,
		"seed":           c.target.Seed,
		"stream":         true,
		"stream_options": map[string]bool{"include_usage": true},
	}
	if c.target.IgnoreEOS {
		body["ignore_eos"] = true
	}
	data, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.target.URL+"/v1/chat/completions", bytes.NewReader(data))
	if err != nil {
		s.Err = err.Error()
		return s
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range c.target.Headers {
		req.Header.Set(k, v)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		s.Err = err.Error()
		return s
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		s.Err = fmt.Sprintf("status %d: %s", resp.StatusCode, msg)
		return s
	}

	chunks := 0
	stream := router.NewStream(resp.Body, c.target.Timeout, cancel)
	for {
		ev, err := stream.Next()
		if err != nil {
			s.Err = err.Error()
			return s
		}
		if ev.HasToken {
			s.Last = time.Since(start)
			if chunks == 0 {
				s.First = s.Last
			}
			chunks++
		}
		if ev.Usage != nil {
			s.PromptTokens, s.OutputTokens = ev.Usage.PromptTokens, ev.Usage.CompletionTokens
		}
		if ev.Done {
			break
		}
	}
	io.Copy(io.Discard, resp.Body) // so the connection is reused
	switch {
	case chunks == 0:
		s.Err = "no tokens in the response"
	case s.OutputTokens == 0:
		s.Err = "server reported no token usage"
	}
	return s
}

// Closed keeps concurrency requests in flight: each client waits for its
// answer before sending the next. A slow server therefore gets less load,
// which is why this flatters it; use it to find maximum throughput.
func (c *Client) Closed(ctx context.Context, concurrency, requests, promptTokens int) []Sample {
	start := time.Now()
	var next atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	samples := []Sample{}
	for range concurrency {
		wg.Go(func() {
			for next.Add(1) <= int64(requests) && ctx.Err() == nil {
				s := c.do(ctx, start, time.Since(start), promptTokens)
				mu.Lock()
				samples = append(samples, s)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return samples
}

// Open sends requests at random (Poisson) times averaging rate per second,
// whether or not earlier ones have finished, like independent users do.
func (c *Client) Open(ctx context.Context, rate float64, requests, promptTokens int) []Sample {
	var mu sync.Mutex
	var wg sync.WaitGroup
	samples := []Sample{}
	schedule := arrivals(rate, requests, c.target.Seed)
	start := time.Now()
	for _, at := range schedule {
		select {
		case <-time.After(at - time.Since(start)):
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			s := c.do(ctx, start, at, promptTokens)
			mu.Lock()
			samples = append(samples, s)
			mu.Unlock()
		})
	}
	wg.Wait()
	return samples
}

// arrivals is fixed before the run starts, so it can't react to the server.
func arrivals(rate float64, n int, seed uint64) []time.Duration {
	rng := rand.New(rand.NewPCG(seed, 1))
	out := make([]time.Duration, n)
	var t float64
	for i := range out {
		t += rng.ExpFloat64() / rate
		out[i] = time.Duration(t * float64(time.Second))
	}
	return out
}
