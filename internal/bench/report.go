package bench

import (
	_ "embed"
	"html/template"
	"io"
	"time"
)

const (
	ModeClosed = "closed"
	ModeOpen   = "open"
)

type Point struct {
	Mode         string  `json:"mode"`
	Concurrency  int     `json:"concurrency,omitempty"`
	RatePerS     float64 `json:"rate_per_s,omitempty"`
	PromptTarget int     `json:"prompt_target"`
	// TTFT of the same light load before every point. If it moves, the
	// machine changed, not just the load.
	ControlTTFTMs float64 `json:"control_ttft_ms,omitempty"`
	Summary
	Samples []Sample `json:"samples,omitempty"`
}

// Result is everything needed to judge, and repeat, one benchmark run.
type Result struct {
	Label     string    `json:"label"`
	Note      string    `json:"note,omitempty"`
	URL       string    `json:"url"`
	Model     string    `json:"model"`
	Commit    string    `json:"commit,omitempty"`
	Host      string    `json:"host"`
	StartedAt time.Time `json:"started_at"`
	MaxTokens int       `json:"max_tokens"`
	IgnoreEOS bool      `json:"ignore_eos"`
	Seed      uint64    `json:"seed"`
	SLO       SLO       `json:"slo"`
	Complete  bool      `json:"complete"` // false when interrupted
	Points    []Point   `json:"points"`
}

//go:embed report.html
var reportHTML string

var reportTemplate = template.Must(template.New("report").Parse(reportHTML))

// WriteReport renders results as one self-contained page.
func WriteReport(w io.Writer, results []Result) error {
	for i := range results {
		points := make([]Point, len(results[i].Points))
		for j, p := range results[i].Points {
			p.Samples = nil // the page only needs summaries
			points[j] = p
		}
		results[i].Points = points
	}
	return reportTemplate.Execute(w, results)
}
