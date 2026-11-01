package errs

import "errors"

var (
	ErrNotFound   = errors.New("resource not found")
	ErrDuplicate  = errors.New("resource already exists")
	ErrValidation = errors.New("validation error")

	// ErrLeaseLost means this worker no longer owns the job (its lease
	// expired and the reaper requeued it), so it must not write a result.
	ErrLeaseLost = errors.New("job lease lost")
)
