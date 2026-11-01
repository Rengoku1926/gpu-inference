package handler

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/service"
)

const idempotencyKeyHeader = "Idempotency-Key"

type JobHandler struct {
	jobService *service.JobService
}

func NewJobHandler(jobService *service.JobService) *JobHandler {
	return &JobHandler{jobService: jobService}
}

// HandleSubmit enqueues a job: 202 for a new job, 200 when the
// Idempotency-Key matched one already submitted.
func (h *JobHandler) HandleSubmit(w http.ResponseWriter, r *http.Request) {
	var req model.InferenceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, r, err)
		return
	}

	job, created, err := h.jobService.Submit(r.Context(), model.CreateJobInput{
		ModelName:      r.PathValue("name"),
		Request:        req,
		IdempotencyKey: r.Header.Get(idempotencyKeyHeader),
	})
	if err != nil {
		writeError(w, r, err)
		return
	}

	w.Header().Set("Location", fmt.Sprintf("/api/v1/jobs/%d", job.ID))
	status := http.StatusAccepted
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, job)
}

func (h *JobHandler) HandleGet(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, r, fmt.Errorf("%w: job id must be a positive integer", errs.ErrValidation))
		return
	}

	job, err := h.jobService.Get(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (h *JobHandler) HandleList(w http.ResponseWriter, r *http.Request) {
	limit := 0
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			writeError(w, r, fmt.Errorf("%w: limit must be an integer", errs.ErrValidation))
			return
		}
		limit = n
	}

	jobs, err := h.jobService.List(r.Context(), model.JobStatus(r.URL.Query().Get("status")), limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}
