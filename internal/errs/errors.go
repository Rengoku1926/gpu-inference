package errs

import "errors"

var (
	ErrNotFound   = errors.New("resource not found")
	ErrDuplicate  = errors.New("resource already exists")
	ErrValidation = errors.New("validation error")

	// ErrUnavailable means no replica could take the request right now.
	ErrUnavailable = errors.New("service unavailable")

	// ErrOverloaded means the request was turned away before reaching a
	// replica, because too many are already waiting.
	ErrOverloaded = errors.New("overloaded")

	// ErrLeaseLost means this worker no longer owns the job (its lease
	// expired and the reaper requeued it), so it must not write a result.
	ErrLeaseLost = errors.New("job lease lost")
)
