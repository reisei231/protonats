// Package status defines the typed errors exchanged by Protonats RPC peers.
//
// Codes have the same names and numbers as gRPC codes, but the package does
// not depend on gRPC.
package status

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// Code classifies an RPC error.
type Code uint32

// Status codes. The numbers are part of the wire protocol.
const (
	OK Code = iota
	Canceled
	Unknown
	InvalidArgument
	DeadlineExceeded
	NotFound
	AlreadyExists
	PermissionDenied
	ResourceExhausted
	FailedPrecondition
	Aborted
	OutOfRange
	Unimplemented
	Internal
	Unavailable
	DataLoss
	Unauthenticated
)

var names = [...]string{
	"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded",
	"NotFound", "AlreadyExists", "PermissionDenied", "ResourceExhausted",
	"FailedPrecondition", "Aborted", "OutOfRange", "Unimplemented", "Internal",
	"Unavailable", "DataLoss", "Unauthenticated",
}

// String returns the name of the code.
func (c Code) String() string {
	if c.Valid() {
		return names[c]
	}
	return "Code(" + strconv.FormatUint(uint64(c), 10) + ")"
}

// Valid reports whether c is a known code.
func (c Code) Valid() bool { return int(c) < len(names) }

// Error is an RPC error. The code, the message and the details are sent to the
// caller; the wrapped cause never leaves the process.
type Error struct {
	code    Code
	message string
	details []*anypb.Any
	cause   error
}

// Sentinels for errors.Is. They match any *Error with the same code.
var (
	ErrCanceled           = &Error{code: Canceled}
	ErrUnknown            = &Error{code: Unknown}
	ErrInvalidArgument    = &Error{code: InvalidArgument}
	ErrDeadlineExceeded   = &Error{code: DeadlineExceeded}
	ErrNotFound           = &Error{code: NotFound}
	ErrAlreadyExists      = &Error{code: AlreadyExists}
	ErrPermissionDenied   = &Error{code: PermissionDenied}
	ErrResourceExhausted  = &Error{code: ResourceExhausted}
	ErrFailedPrecondition = &Error{code: FailedPrecondition}
	ErrAborted            = &Error{code: Aborted}
	ErrOutOfRange         = &Error{code: OutOfRange}
	ErrUnimplemented      = &Error{code: Unimplemented}
	ErrInternal           = &Error{code: Internal}
	ErrUnavailable        = &Error{code: Unavailable}
	ErrDataLoss           = &Error{code: DataLoss}
	ErrUnauthenticated    = &Error{code: Unauthenticated}
)

// New returns an error with a message that is safe to show to the caller.
func New(code Code, message string) *Error {
	return &Error{code: normalize(code), message: message}
}

// Errorf is New with formatting. It does not support %w; use Wrap.
func Errorf(code Code, format string, args ...any) *Error {
	return New(code, fmt.Sprintf(format, args...))
}

// Wrap returns an error that keeps cause for errors.Is and errors.As in this
// process. Only the code and the message are sent to the caller.
func Wrap(code Code, cause error, message string) *Error {
	e := New(code, message)
	e.cause = cause
	return e
}

// normalize keeps an error from claiming success or an undefined code.
func normalize(c Code) Code {
	if c == OK || !c.Valid() {
		return Unknown
	}
	return c
}

// WithDetails returns a copy of e with additional protobuf details. Details are
// sent to the caller.
func (e *Error) WithDetails(details ...proto.Message) (*Error, error) {
	out := *e
	out.details = append([]*anypb.Any(nil), e.details...)
	for _, d := range details {
		if a, ok := d.(*anypb.Any); ok {
			out.details = append(out.details, a)
			continue
		}
		a, err := anypb.New(d)
		if err != nil {
			return nil, fmt.Errorf("status: encode detail: %w", err)
		}
		out.details = append(out.details, a)
	}
	return &out, nil
}

// Code returns the status code.
func (e *Error) Code() Code { return e.code }

// Message returns the message sent to the caller.
func (e *Error) Message() string { return e.message }

// Details returns the packed details. Unpack them with (*anypb.Any).UnmarshalNew.
func (e *Error) Details() []*anypb.Any { return e.details }

// Error implements error. The text includes the local cause, so log it but do
// not send it to a caller.
func (e *Error) Error() string {
	s := "protonats: " + e.code.String()
	if e.message != "" {
		s += ": " + e.message
	}
	if e.cause != nil {
		s += ": " + e.cause.Error()
	}
	return s
}

// Unwrap returns the local cause.
func (e *Error) Unwrap() error { return e.cause }

// Is matches the package sentinels by code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.message == "" && t.cause == nil && len(t.details) == 0 && t.code == e.code
}

// CodeOf returns the code of err: OK for nil, the code of the first *Error in
// the chain, Canceled or DeadlineExceeded for context errors, Unknown
// otherwise.
func CodeOf(err error) Code {
	var e *Error
	switch {
	case err == nil:
		return OK
	case errors.As(err, &e):
		return e.code
	case errors.Is(err, context.Canceled):
		return Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return DeadlineExceeded
	}
	return Unknown
}

// Public converts a handler error into the error shown to the caller. Errors
// that are not *Error become Internal with a generic message, because their
// text may contain internal data.
func Public(err error) *Error {
	var e *Error
	switch {
	case err == nil:
		return nil
	case errors.As(err, &e):
		return &Error{code: normalize(e.code), message: e.message, details: e.details, cause: err}
	case errors.Is(err, context.Canceled):
		return Wrap(Canceled, err, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return Wrap(DeadlineExceeded, err, "deadline exceeded")
	}
	return Wrap(Internal, err, "internal error")
}
