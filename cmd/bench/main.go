// Command bench load tests an OpenAI-compatible endpoint.
//
//	bench run -model gemma -concurrency 1,2,4 -rates 0.5,1 -prompts 64,512 -out results/a.json
//	bench report -out results/report.html results/a.json results/b.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/bench"
)

const maxReportRuns = 3 // the report's palette is only colorblind-safe up to three

func main() {
	if len(os.Args) < 2 {
		fail(errors.New("usage: bench run|report [flags]"))
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = run(os.Args[2:])
	case "report":
		err = report(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "bench:", err)
	os.Exit(1)
}

func run(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	url := fs.String("url", "http://localhost:8080", "base URL, without /v1")
	model := fs.String("model", "", "model name (required)")
	label := fs.String("label", "run", "name of this run in reports, e.g. the server's batch size")
	note := fs.String("note", "", "anything a reader should know about this run")
	concurrency := fs.String("concurrency", "", "closed loop: client counts, comma separated")
	rates := fs.String("rates", "", "open loop: requests per second, comma separated")
	prompts := fs.String("prompts", "64", "approximate prompt lengths in tokens, comma separated")
	requests := fs.Int("requests", 100, "requests per point; below 100 p99 is just the slowest")
	maxTokens := fs.Int("max-tokens", 128, "output tokens per request")
	ignoreEOS := fs.Bool("ignore-eos", false, "always generate max-tokens (vLLM only)")
	warmup := fs.Int("warmup", 2, "unmeasured requests before the first point")
	cooldown := fs.Duration("cooldown", 0, "idle time before each point, for hardware that slows down when hot")
	control := fs.Int("control", 5, "requests in the fixed check before each point; it shows drift")
	timeout := fs.Duration("timeout", 5*time.Minute, "per request")
	seed := fs.Uint64("seed", 1, "arrival times, prompts and the order of points")
	sloTTFT := fs.Duration("slo-ttft", time.Second, "for goodput")
	sloTPOT := fs.Duration("slo-tpot", 50*time.Millisecond, "for goodput")
	commit := fs.String("commit", "", "git commit being measured")
	out := fs.String("out", "", "result file (required)")
	fs.Parse(args)

	cs, err1 := floats(*concurrency)
	rs, err2 := floats(*rates)
	ps, err3 := floats(*prompts)
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	if *model == "" || *out == "" || len(cs)+len(rs) == 0 || len(ps) == 0 || *requests < 1 || *control < 0 || *warmup < 0 {
		return errors.New("-model, -out, -prompts and one of -concurrency or -rates are required")
	}
	headers, err := parseHeaders(os.Getenv("BENCH_HEADERS"))
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	base := strings.TrimRight(*url, "/")
	client := bench.NewClient(bench.Target{
		URL: base, Model: *model, MaxTokens: *maxTokens, IgnoreEOS: *ignoreEOS,
		Timeout: *timeout, Headers: headers, Seed: *seed,
	})
	slo := bench.SLO{TTFT: *sloTTFT, TPOT: *sloTPOT}
	res := bench.Result{
		Label: *label, Note: *note, URL: base, Model: *model, Commit: *commit,
		Host: runtime.GOOS + "/" + runtime.GOARCH, StartedAt: time.Now(),
		MaxTokens: *maxTokens, IgnoreEOS: *ignoreEOS, Seed: *seed, SLO: slo,
	}

	if *warmup > 0 {
		for _, s := range client.Closed(ctx, 1, *warmup, int(ps[0])) {
			if s.Err != "" {
				return fmt.Errorf("warmup failed: %s", s.Err)
			}
		}
	}

	add := func(p bench.Point, samples []bench.Sample) error {
		if ctx.Err() != nil {
			return nil // a half measured point is not a result
		}
		p.Samples, p.Summary = samples, bench.Summarize(samples, slo)
		res.Points = append(res.Points, p)
		load := fmt.Sprintf("%d clients", p.Concurrency)
		if p.Mode == bench.ModeOpen {
			load = fmt.Sprintf("%g/s", p.RatePerS)
		}
		fmt.Printf("%-6s %-10s prompt %-5d  %4d ok %3d err  ttft p50 %7.0f p99 %7.0f ms  tpot p50 %6.1f ms  %6.1f tok/s  goodput %.2f/s  control %.0f ms\n",
			p.Mode, load, p.PromptTarget, p.Requests-p.Errors, p.Errors, p.TTFT.P50, p.TTFT.P99, p.TPOT.P50, p.TokensPerS, p.GoodputPerS, p.ControlTTFTMs)
		return save(*out, res) // after every point, so a crash loses little
	}

	var plan []bench.Point
	for _, prompt := range ps {
		for _, c := range cs {
			plan = append(plan, bench.Point{Mode: bench.ModeClosed, Concurrency: int(c), PromptTarget: int(prompt)})
		}
		for _, r := range rs {
			plan = append(plan, bench.Point{Mode: bench.ModeOpen, RatePerS: r, PromptTarget: int(prompt)})
		}
	}
	// Run in order, a sweep would confuse more load with a machine that is
	// getting slower over time.
	rng := rand.New(rand.NewPCG(*seed, 2))
	rng.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })

	for _, p := range plan {
		select {
		case <-time.After(*cooldown):
		case <-ctx.Done():
		}
		awake := bench.NewSleepCheck()
		if *control > 0 {
			check := bench.Summarize(client.Closed(ctx, 1, *control, int(ps[0])), slo)
			if check.Errors == check.Requests && ctx.Err() == nil {
				return fmt.Errorf("control check failed: %s", check.FirstError)
			}
			p.ControlTTFTMs = check.TTFT.P50
		}
		var samples []bench.Sample
		if p.Mode == bench.ModeOpen {
			samples = client.Open(ctx, p.RatePerS, *requests, p.PromptTarget)
		} else {
			samples = client.Closed(ctx, p.Concurrency, *requests, p.PromptTarget)
		}
		if slept := awake.Slept(); slept > time.Second && ctx.Err() == nil {
			return fmt.Errorf("the machine slept for about %s or its clock was changed during this point, which is not saved; "+
				"keep the lid open and run again", slept.Round(time.Second))
		}
		if err := add(p, samples); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return errors.New("interrupted; finished points are saved")
	}
	res.Complete = true
	return save(*out, res)
}

func report(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	out := fs.String("out", "report.html", "HTML file to write")
	fs.Parse(args)
	if n := fs.NArg(); n < 1 || n > maxReportRuns {
		return fmt.Errorf("give 1 to %d result files", maxReportRuns)
	}

	var results []bench.Result
	for _, path := range fs.Args() {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var r bench.Result
		if err := json.Unmarshal(data, &r); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		results = append(results, r)
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	if err := bench.WriteReport(f, results); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func save(path string, res bench.Result) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func floats(list string) ([]float64, error) {
	var out []float64
	for item := range strings.SplitSeq(list, ",") {
		if item = strings.TrimSpace(item); item == "" {
			continue
		}
		v, err := strconv.ParseFloat(item, 64)
		if err != nil || !(v > 0) || v > 1e6 {
			return nil, fmt.Errorf("%q is not a positive number", item)
		}
		out = append(out, v)
	}
	return out, nil
}

// parseHeaders reads Name=value,Name=value from the environment, so tokens
// don't end up in shell history or process listings.
func parseHeaders(s string) (map[string]string, error) {
	out := map[string]string{}
	for item := range strings.SplitSeq(s, ",") {
		if item == "" {
			continue
		}
		k, v, ok := strings.Cut(item, "=")
		if !ok {
			return nil, errors.New("BENCH_HEADERS must look like Name=value,Name=value")
		}
		out[k] = v
	}
	return out, nil
}
