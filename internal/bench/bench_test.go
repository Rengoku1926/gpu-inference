package bench

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// server answers with a known TTFT and gap between tokens.
func server(t *testing.T, ttft, gap time.Duration, tokens, perChunk int) (*Client, *[]string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		// A chunk with a role but no text is not a first token.
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(ttft)
		for i := range tokens / perChunk {
			if i > 0 {
				time.Sleep(gap)
			}
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
			w.(http.Flusher).Flush()
		}
		time.Sleep(30 * time.Millisecond) // trailing usage isn't token time
		fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":%d}}\n\ndata: [DONE]\n\n", tokens)
	}))
	t.Cleanup(srv.Close)
	return NewClient(Target{URL: srv.URL, Model: "m", MaxTokens: 8, Timeout: 10 * time.Second, Seed: 1}), &bodies
}

func near(t *testing.T, what string, got, want, slack float64) {
	t.Helper()
	if math.Abs(got-want) > slack {
		t.Errorf("%s = %.1f, want %.1f ± %.1f", what, got, want, slack)
	}
}

func TestMeasuresKnownLatency(t *testing.T) {
	c, _ := server(t, 200*time.Millisecond, 40*time.Millisecond, 6, 1)
	sum := Summarize(c.Closed(context.Background(), 1, 2, 5), SLO{})
	near(t, "ttft", sum.TTFT.P50, 200, 40)
	near(t, "tpot", sum.TPOT.P50, 40, 10)
	near(t, "e2e", sum.E2E.P50, 430, 70)
	near(t, "tokens/s", sum.TokensPerS, 6/0.43, 2)
	if sum.Errors != 0 || sum.OutputTokens != 6 || sum.PromptTokens != 9 {
		t.Errorf("summary %+v", sum)
	}
}

func TestTPOTCountsTokensNotChunks(t *testing.T) {
	c, _ := server(t, 0, 50*time.Millisecond, 6, 2) // 3 chunks, 100 ms, 6 tokens
	near(t, "tpot", Summarize(c.Closed(context.Background(), 1, 1, 5), SLO{}).TPOT.P50, 20, 5)
}

func TestClosedLoopHoldsConcurrency(t *testing.T) {
	c, bodies := server(t, 100*time.Millisecond, 0, 1, 1)
	start := time.Now()
	n := len(c.Closed(context.Background(), 4, 8, 5))
	near(t, "ms for 2 rounds", ms(time.Since(start)), 260, 80)
	if n != 8 || len(*bodies) != 8 {
		t.Fatalf("%d samples, %d requests", n, len(*bodies))
	}
}

// The reason open loop exists: a slow server must not slow the arrivals.
func TestOpenLoopKeepsSendingToASlowServer(t *testing.T) {
	c, _ := server(t, 600*time.Millisecond, 0, 1, 1)
	samples := c.Open(context.Background(), 50, 20, 5) // 0.4 s of arrivals
	var lastSent time.Duration
	for _, s := range samples {
		lastSent = max(lastSent, s.Sent)
	}
	want := arrivals(50, 20, 1)[19]
	near(t, "last send ms", ms(lastSent), ms(want), 60)
	if sum := Summarize(samples, SLO{}); len(samples) != 20 || sum.Unfinished < 10 {
		t.Errorf("%d samples, unfinished %d", len(samples), sum.Unfinished)
	}
}

func TestArrivalsAverageTheRate(t *testing.T) {
	a := arrivals(10, 20000, 7)
	near(t, "seconds", a[len(a)-1].Seconds(), 2000, 60)
	var short int // exponential gaps: 63% are below the mean
	for i := 1; i < len(a); i++ {
		if a[i]-a[i-1] < 100*time.Millisecond {
			short++
		}
	}
	near(t, "share below mean", float64(short)/float64(len(a)), 0.632, 0.02)
	if arrivals(10, 5, 7)[4] != a[4] {
		t.Error("same seed gave a different schedule")
	}
}

func TestPromptsNeverShareAPrefix(t *testing.T) {
	c, bodies := server(t, 0, 0, 1, 1)
	c.Closed(context.Background(), 2, 10, 50)
	seen := map[string]bool{}
	for _, b := range *bodies {
		_, content, _ := strings.Cut(b, `"content":"`)
		id, _, _ := strings.Cut(content, " ")
		if id == "" || seen[id] {
			t.Fatalf("prompt starts with %q again", id)
		}
		seen[id] = true
	}
}

func TestFailuresAreCountedNotTimed(t *testing.T) {
	for name, body := range map[string]string{
		"status":    "",
		"cut":       "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
		"no tokens": "data: {\"choices\":[],\"usage\":{\"completion_tokens\":1}}\n\ndata: [DONE]\n\n",
		"no usage":  "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n",
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if body == "" {
				w.WriteHeader(503)
			}
			fmt.Fprint(w, body)
		}))
		c := NewClient(Target{URL: srv.URL, Timeout: time.Second})
		sum := Summarize(c.Closed(context.Background(), 1, 1, 5), SLO{TTFT: time.Hour, TPOT: time.Hour})
		srv.Close()
		if sum.Errors != 1 || sum.FirstError == "" || sum.GoodputPerS != 0 || sum.TTFT.P50 != 0 {
			t.Errorf("%s: %+v", name, sum)
		}
	}
}

func TestSummarizeCountsFromSchedule(t *testing.T) {
	sec := time.Second
	sum := Summarize([]Sample{
		{Scheduled: 0, Sent: 0, First: sec, Last: 2 * sec, End: 2 * sec, OutputTokens: 11},
		// Sent 3 s late: that wait is part of what the user felt.
		{Scheduled: sec, Sent: 4 * sec, First: 5 * sec, Last: 6 * sec, End: 6 * sec, OutputTokens: 11},
	}, SLO{TTFT: 2 * sec, TPOT: 200 * time.Millisecond})
	near(t, "ttft max", sum.TTFT.Max, 4000, 0.1)
	near(t, "send delay", sum.MaxSendDelayMs, 3000, 0.1)
	near(t, "tpot", sum.TPOT.P50, 100, 0.1)
	near(t, "tok/s", sum.TokensPerS, 22.0/6, 0.01)
	near(t, "goodput", sum.GoodputPerS, 1.0/6, 0.01)
}

func TestPercentileIsNearestRank(t *testing.T) {
	v := make([]float64, 100)
	for i := range v {
		v[i] = float64(i + 1)
	}
	for p, want := range map[float64]float64{50: 50, 90: 90, 99: 99, 100: 100} {
		near(t, fmt.Sprint("p", p), percentile(v, p), want, 0)
	}
	near(t, "p99 of 10", percentile(v[:10], 99), 10, 0)
	near(t, "p50 of 1", percentile(v[:1], 50), 1, 0)
}

func TestReportEscapesLabels(t *testing.T) {
	var b bytes.Buffer
	if err := WriteReport(&b, []Result{{Label: "</script><script>alert(1)"}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(b.String(), "</script><script>alert") {
		t.Fatal("label was not escaped")
	}
}

func TestSleepCheck(t *testing.T) {
	c := NewSleepCheck()
	time.Sleep(20 * time.Millisecond)
	if got := c.Slept(); got > 10*time.Millisecond {
		t.Errorf("awake, but reported %s", got)
	}
	// Moving only the wall clock is what sleep looks like to the process.
	for _, d := range []time.Duration{9 * time.Minute, -time.Minute} {
		if got := clockGap(time.Minute+d, time.Minute); got != d.Abs() {
			t.Errorf("gap = %s, want %s", got, d.Abs())
		}
	}
}
