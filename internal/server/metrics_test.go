package server_test

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func scrape(t *testing.T, url string) map[string]*dto.MetricFamily {
	t.Helper()
	resp, err := http.Get(url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	p := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := p.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return fams
}

func outcomes(t *testing.T, url string) map[string]float64 {
	out := map[string]float64{}
	if f := scrape(t, url)["gpu_chat_requests_total"]; f != nil {
		for _, m := range f.Metric {
			out[m.Label[0].GetValue()] = m.Counter.GetValue()
		}
	}
	return out
}

func TestMetricsMeasureAStream(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		for range 5 {
			send(w, "x")
			time.Sleep(40 * time.Millisecond)
		}
		sendDone(w)
	})
	url := serve(t, newRouter(up))
	post(t, url, streamBody)

	f := scrape(t, url)
	ttft := f["gpu_chat_ttft_seconds"].Metric[0].Histogram
	tpot := f["gpu_chat_tpot_seconds"].Metric[0].Histogram
	if v := ttft.GetSampleSum(); ttft.GetSampleCount() != 1 || v < .14 || v > .25 {
		t.Errorf("ttft %v", v)
	}
	if v := tpot.GetSampleSum(); tpot.GetSampleCount() != 1 || v < .035 || v > .06 {
		t.Errorf("tpot %v", v)
	}
	if v := f["gpu_chat_output_chunks_total"].Metric[0].Counter.GetValue(); v != 5 {
		t.Errorf("chunks %v", v)
	}
	if v := f["gpu_chat_in_flight"].Metric[0].Gauge.GetValue(); v != 0 {
		t.Errorf("in flight %v after the request", v)
	}
}

func TestMetricsOutcomes(t *testing.T) {
	cut := func(w http.ResponseWriter, r *http.Request) { send(w, "x") }
	for want, do := range map[string]func() string{
		"ok": func() string {
			u := serve(t, newRouter(upstream(t, func(w http.ResponseWriter, r *http.Request) { send(w, "x"); sendDone(w) })))
			post(t, u, streamBody)
			return u
		},
		"cut":        func() string { u := serve(t, newRouter(upstream(t, cut))); post(t, u, streamBody); return u },
		"rejected":   func() string { u := serve(t, newRouter()); post(t, u, `{`); return u },
		"no_replica": func() string { u := serve(t, newRouter()); post(t, u, streamBody); return u },
		"error": func() string {
			u := serve(t, newRouter(upstream(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) })))
			post(t, u, streamBody)
			return u
		},
		"client_gone": func() string {
			u := serve(t, newRouter(upstream(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				send(w, "x")
				select {
				case <-r.Context().Done():
				case <-time.After(250 * time.Millisecond):
				}
			})))
			resp, err := http.Post(u+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Read(make([]byte, 8))
			resp.Body.Close()
			time.Sleep(100 * time.Millisecond)
			return u
		},
	} {
		if got := outcomes(t, do()); len(got) != 1 || got[want] != 1 {
			t.Errorf("%s: got %v", want, got)
		}
	}
}

// A client must not be able to create a time series per request.
func TestMetricsIgnoreUnknownModelNames(t *testing.T) {
	url := serve(t, newRouter())
	for i := range 3 {
		post(t, url, fmt.Sprintf(`{"model":"junk-%d","messages":[{}]}`, i))
	}
	for name, f := range scrape(t, url) {
		if strings.Contains(f.String(), "junk") {
			t.Errorf("%s has a client supplied label", name)
		}
	}
}

// A renamed metric would leave a dashboard panel silently empty.
func TestDashboardOnlyUsesMetricsWeDefine(t *testing.T) {
	dash, err := os.ReadFile("../../deploy/monitoring/grafana/dashboards/platform.json")
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile("../metrics/metrics.go")
	if err != nil {
		t.Fatal(err)
	}
	names := regexp.MustCompile(`gpu_[a-z_]+`).FindAllString(string(dash), -1)
	if len(names) < 10 {
		t.Fatalf("only %d metrics found", len(names))
	}
	for _, n := range names {
		if !strings.Contains(string(src), `"`+strings.TrimSuffix(n, "_bucket")+`"`) && !strings.HasPrefix(n, "gpu_cache") {
			t.Errorf("dashboard uses %s, which is not defined", n)
		}
	}
}
