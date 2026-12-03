package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/metrics"
	"github.com/Rengoku1926/gpu-inference/internal/middleware"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/router"
	"github.com/Rengoku1926/gpu-inference/internal/service"
)

// A client that can't take a write for this long is disconnected.
const clientWriteTimeout = 30 * time.Second

// statusClientClosed is nginx's code for a client that went away; it is only
// for our logs, since nobody is left to receive it.
const statusClientClosed = 499

// ChatHandler serves the OpenAI chat API, streaming tokens as they arrive.
type ChatHandler struct {
	router  *router.Router
	metrics *metrics.Chat
}

func NewChatHandler(r *router.Router, m *metrics.Chat) *ChatHandler {
	return &ChatHandler{router: r, metrics: m}
}

func (h *ChatHandler) HandleCompletions(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	outcome := metrics.OutcomeError // unless a path below says otherwise
	h.metrics.InFlight.Inc()
	defer func() {
		h.metrics.InFlight.Dec()
		h.metrics.Requests.WithLabelValues(outcome).Inc()
	}()
	fail := func(err error) {
		outcome = outcomeOf(r, err)
		writeChatError(w, r, err)
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		fail(fmt.Errorf("%w: cannot read body: %s", errs.ErrValidation, err.Error()))
		return
	}
	req, err := service.ParseChatRequest(body)
	if err != nil {
		fail(err)
		return
	}

	// The server's write timeout covers the whole request and would cut off a
	// long generation, so every write below sets its own deadline instead.
	rc := http.NewResponseController(w)

	resp, err := h.router.Open(r.Context(), req.Model, req.Stream, func(m *model.Model) ([]byte, error) {
		return req.Body(m.HFRepo)
	})
	if err != nil {
		rc.SetWriteDeadline(time.Now().Add(clientWriteTimeout))
		fail(err)
		return
	}
	defer resp.Close()
	h.metrics.Retries.WithLabelValues(req.Model).Add(float64(resp.Attempts - 1))

	if !req.Stream {
		data, err := io.ReadAll(resp)
		rc.SetWriteDeadline(time.Now().Add(clientWriteTimeout))
		if err != nil {
			fail(err)
			return
		}
		outcome = metrics.OutcomeOK
		w.Header().Set("Content-Type", resp.ContentType)
		w.Write(data)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no") // nginx would hold tokens back
	w.WriteHeader(http.StatusOK)

	first, last, chunks, err := relay(w, rc, resp.Stream)
	h.metrics.Finish(req.Model, start, first, last, chunks)
	var ttft time.Duration
	if chunks > 0 {
		ttft = first.Sub(start)
	}

	log := zerolog.Ctx(r.Context()).With().
		Str("model", req.Model).
		Int64("replica_id", resp.ReplicaID).
		Int("attempts", resp.Attempts).
		Dur("ttft", ttft).
		Int("chunks", chunks).
		Dur("duration", time.Since(start)).
		Logger()
	switch {
	case err == nil:
		outcome = metrics.OutcomeOK
		log.Info().Msg("stream finished")
	case r.Context().Err() != nil || errors.Is(err, errClientWrite):
		outcome = metrics.OutcomeClientGone
		log.Info().Msg("client disconnected, generation cancelled")
	default:
		outcome = metrics.OutcomeCut
		log.Error().Err(err).Msg("stream failed")
		// 200 is already sent, so the error goes in-band and [DONE] is left
		// out: a client can't mistake a cut answer for a complete one.
		data, _ := json.Marshal(chatErrorBody("the replica failed before finishing", "upstream_error", r))
		rc.SetWriteDeadline(time.Now().Add(clientWriteTimeout))
		fmt.Fprintf(w, "data: %s\n\n", data)
		rc.Flush()
	}
}

var errClientWrite = errors.New("write to client failed")

// relay forwards events one by one, flushing each so it isn't buffered.
func relay(w io.Writer, rc *http.ResponseController, s *router.Stream) (first, last time.Time, chunks int, err error) {
	for {
		ev, err := s.Next()
		if err != nil {
			return first, last, chunks, err
		}
		rc.SetWriteDeadline(time.Now().Add(clientWriteTimeout))
		if _, err := fmt.Fprintf(w, "data: %s\n\n", ev.Data); err != nil {
			return first, last, chunks, errors.Join(errClientWrite, err)
		}
		if err := rc.Flush(); err != nil {
			return first, last, chunks, errors.Join(errClientWrite, err)
		}
		if ev.HasToken {
			last = time.Now()
			if chunks == 0 {
				first = last
			}
			chunks++
		}
		if ev.Done {
			return first, last, chunks, nil
		}
	}
}

func outcomeOf(r *http.Request, err error) string {
	var upstream *router.UpstreamError
	switch {
	case r.Context().Err() != nil:
		return metrics.OutcomeClientGone
	case errors.Is(err, errs.ErrValidation), errors.Is(err, errs.ErrNotFound):
		return metrics.OutcomeRejected
	case errors.Is(err, errs.ErrOverloaded):
		return metrics.OutcomeShed
	case errors.Is(err, errs.ErrUnavailable):
		return metrics.OutcomeNoReplica
	case errors.As(err, &upstream) && (upstream.Status == http.StatusBadRequest || upstream.Status == http.StatusUnprocessableEntity):
		return metrics.OutcomeRejected
	}
	return metrics.OutcomeError
}

type chatError struct {
	Error chatErrorDetail `json:"error"`
}

type chatErrorDetail struct {
	Message   string `json:"message"`
	Type      string `json:"type"`
	RequestID string `json:"request_id,omitempty"`
}

func chatErrorBody(message, kind string, r *http.Request) chatError {
	return chatError{chatErrorDetail{Message: message, Type: kind, RequestID: middleware.GetRequestID(r.Context())}}
}

// writeChatError is writeError in the shape OpenAI clients expect.
func writeChatError(w http.ResponseWriter, r *http.Request, err error) {
	log := zerolog.Ctx(r.Context())
	var upstream *router.UpstreamError
	var shed *router.ShedError

	switch {
	case errors.Is(err, errs.ErrValidation):
		writeJSON(w, http.StatusBadRequest, chatErrorBody(err.Error(), "invalid_request_error", r))
	case errors.Is(err, errs.ErrNotFound):
		writeJSON(w, http.StatusNotFound, chatErrorBody(err.Error(), "invalid_request_error", r))
	case errors.As(err, &shed):
		// 503, not 429: the service is full, the client did nothing wrong.
		// 429 is kept for per-client limits.
		w.Header().Set("Retry-After", strconv.Itoa(max(1, int(shed.RetryAfter.Seconds()))))
		writeJSON(w, http.StatusServiceUnavailable, chatErrorBody(err.Error(), "overloaded_error", r))
	case errors.Is(err, errs.ErrUnavailable):
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, chatErrorBody(err.Error(), "unavailable_error", r))
	case errors.As(err, &upstream) && (upstream.Status == http.StatusBadRequest || upstream.Status == http.StatusUnprocessableEntity):
		// The replica rejected the client's input, e.g. the prompt is too long.
		log.Warn().Err(err).Msg("replica rejected request")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(upstream.Status)
		w.Write(upstream.Body)
	case errors.As(err, &upstream):
		// Anything else (401, 404, 500) is our setup; don't expose its body.
		log.Error().Err(err).Msg("replica error")
		writeJSON(w, http.StatusBadGateway, chatErrorBody("the replica returned an error", "upstream_error", r))
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		w.WriteHeader(statusClientClosed)
	default:
		log.Error().Err(err).Msg("chat request failed")
		writeJSON(w, http.StatusInternalServerError, chatErrorBody("internal server error", "server_error", r))
	}
}
