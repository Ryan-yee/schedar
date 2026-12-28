package schedar

import (
	"encoding/json"
	"fmt"
)

// HandlerFunc executes an SDK task attempt and returns a JSON-serializable result.
type HandlerFunc func(ctx *TaskContext) (any, error)

// HandlerError carries a structured error code and optional exit code back to the scheduler.
type HandlerError struct {
	Code     string
	Message  string
	ExitCode *int32
}

// Error implements the error interface.
func (e *HandlerError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// NewHandlerError constructs a structured HandlerError.
func NewHandlerError(code, message string) *HandlerError {
	return &HandlerError{Code: code, Message: message}
}

// WithExitCode attaches an optional exit code to the error.
func (e *HandlerError) WithExitCode(code int32) *HandlerError {
	e.ExitCode = &code
	return e
}

// SubtaskSpec describes a single child subtask emitted via SpawnSubtasks.
type SubtaskSpec struct {
	NodeKey        string
	Params         any
	ExecutorConfig any
	Priority       int32
}

// RegisterTypedHandler registers a handler that decodes params JSON into P and returns R.
func RegisterTypedHandler[P any, R any](w *Worker, name string, fn func(ctx *TaskContext, params P) (R, error)) {
	w.RegisterHandler(name, func(ctx *TaskContext) (any, error) {
		var params P
		if err := ctx.DecodeParams(&params); err != nil {
			return nil, NewHandlerError("INVALID_INPUT", err.Error())
		}
		res, err := fn(ctx, params)
		if err != nil {
			return nil, err
		}
		// Validate serializability early so caller sees clean error messages.
		if _, err := json.Marshal(res); err != nil {
			return nil, NewHandlerError("OUTPUT_SERIALIZATION_FAILED", err.Error())
		}
		return res, nil
	})
}
