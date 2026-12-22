// Package connectors provides bounded, read-only operational source clients.
package connectors

import "errors"

type State string

const (
	Available   State = "available"
	Unavailable State = "unavailable"
	Error       State = "error"
)

// Result carries data only when the source supplied evidence. An available
// result may contain measured zeroes or optional values that are absent.
type Result[T any] struct {
	State State
	Data  T
	Err   error
}

type Row map[string]any

func available[T any](data T) Result[T] {
	return Result[T]{State: Available, Data: data}
}

func failure[T any](state State, message string) Result[T] {
	return Result[T]{State: state, Err: errors.New(message)}
}
