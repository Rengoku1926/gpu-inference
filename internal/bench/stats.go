// Package bench generates load against an OpenAI-compatible chat endpoint and
// measures what a client would feel.
package bench

import (
	"math"
	"slices"
	"time"
)

// Sample is one request. Times are offsets from the start of the run.
type Sample struct {
	Scheduled    time.Duration `json:"scheduled_ns"` // when it should have been sent
	Sent         time.Duration `json:"sent_ns"`
	First        time.Duration `json:"first_ns"`
	Last         time.Duration `json:"last_ns"`
	End          time.Duration `json:"end_ns"`
	PromptTokens int           `json:"prompt_tokens"`
	OutputTokens int           `json:"output_tokens"`
	Err          string        `json:"error,omitempty"`
}

// Latencies count from the scheduled time. Counting from the actual send
// would hide delay the generator itself added (coordinated omission).
func (s Sample) TTFT() time.Duration { return s.First - s.Scheduled }
func (s Sample) E2E() time.Duration  { return s.End - s.Scheduled }

// TPOT is undefined for a single token.
func (s Sample) TPOT() (time.Duration, bool) {
	if s.OutputTokens < 2 {
		return 0, false
	}
	return (s.Last - s.First) / time.Duration(s.OutputTokens-1), true
}

type SLO struct {
	TTFT time.Duration `json:"ttft_ns"`
	TPOT time.Duration `json:"tpot_ns"`
}

func (o SLO) Met(s Sample) bool {
	tpot, ok := s.TPOT()
	return s.Err == "" && s.TTFT() <= o.TTFT && (!ok || tpot <= o.TPOT)
}

type Dist struct {
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

// Summary is one point of a sweep. Latencies are in milliseconds and cover
// successful requests only, so read them together with Errors.
type Summary struct {
	Requests       int     `json:"requests"`
	Errors         int     `json:"errors"`
	FirstError     string  `json:"first_error,omitempty"`
	DurationS      float64 `json:"duration_s"`
	PromptTokens   float64 `json:"mean_prompt_tokens"`
	OutputTokens   float64 `json:"mean_output_tokens"`
	TTFT           Dist    `json:"ttft_ms"`
	TPOT           Dist    `json:"tpot_ms"`
	E2E            Dist    `json:"e2e_ms"`
	TokensPerS     float64 `json:"output_tokens_per_s"`
	RequestsPerS   float64 `json:"requests_per_s"`
	GoodputPerS    float64 `json:"goodput_per_s"` // requests inside the SLO
	Unfinished     int     `json:"unfinished"`    // in flight when the last request was due
	MaxSendDelayMs float64 `json:"max_send_delay_ms"`
}

func Summarize(samples []Sample, slo SLO) Summary {
	var out Summary
	var ttft, tpot, e2e []float64
	var firstSent, lastEnd, lastSched time.Duration
	var tokens, prompt, good int

	out.Requests = len(samples)
	for i, s := range samples {
		if i == 0 || s.Sent < firstSent {
			firstSent = s.Sent
		}
		lastEnd = max(lastEnd, s.End)
		lastSched = max(lastSched, s.Scheduled)
		out.MaxSendDelayMs = max(out.MaxSendDelayMs, ms(s.Sent-s.Scheduled))
	}
	for _, s := range samples {
		if s.End > lastSched {
			out.Unfinished++
		}
		if s.Err != "" {
			out.Errors++
			if out.FirstError == "" {
				out.FirstError = s.Err
			}
			continue
		}
		ttft = append(ttft, ms(s.TTFT()))
		e2e = append(e2e, ms(s.E2E()))
		if d, ok := s.TPOT(); ok {
			tpot = append(tpot, ms(d))
		}
		tokens += s.OutputTokens
		prompt += s.PromptTokens
		if slo.Met(s) {
			good++
		}
	}

	out.TTFT, out.TPOT, out.E2E = dist(ttft), dist(tpot), dist(e2e)
	if n := float64(len(ttft)); n > 0 {
		out.PromptTokens, out.OutputTokens = float64(prompt)/n, float64(tokens)/n
	}
	if out.DurationS = (lastEnd - firstSent).Seconds(); out.DurationS > 0 {
		out.TokensPerS = float64(tokens) / out.DurationS
		out.RequestsPerS = float64(len(ttft)) / out.DurationS
		out.GoodputPerS = float64(good) / out.DurationS
	}
	return out
}

func dist(v []float64) Dist {
	if len(v) == 0 {
		return Dist{}
	}
	slices.Sort(v)
	return Dist{P50: percentile(v, 50), P90: percentile(v, 90), P99: percentile(v, 99), Max: v[len(v)-1]}
}

// percentile is nearest rank: always a latency that really happened. Below
// 100 samples p99 is simply the maximum.
func percentile(sorted []float64, p float64) float64 {
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[max(rank, 1)-1]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
