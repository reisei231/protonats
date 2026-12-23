package jetstream

import (
	"errors"
	"fmt"
	"time"
)

type retryError struct{ delay time.Duration }

func (e *retryError) Error() string { return fmt.Sprintf("retry requested after %s", e.delay) }

type rejectError struct{ err error }

func (e *rejectError) Error() string { return "rejected: " + e.err.Error() }
func (e *rejectError) Unwrap() error { return e.err }

type deadLetterError struct{ err error }

func (e *deadLetterError) Error() string { return "dead-lettered: " + e.err.Error() }
func (e *deadLetterError) Unwrap() error { return e.err }

var errUnspecified = errors.New("no reason given")

// RetryAfter asks for redelivery after d. When no processing attempts are left,
// the message is given up like after any other error.
func RetryAfter(d time.Duration) error { return &retryError{max(0, d)} }

// Reject gives the message up without a dead letter: it is terminated and the
// reason goes to the error handler.
func Reject(err error) error {
	if err == nil {
		err = errUnspecified
	}
	return &rejectError{err}
}

// DeadLetter moves the message to the dead-letter stream now. A consumer
// without a dead-letter stream treats it as an ordinary error.
func DeadLetter(err error) error {
	if err == nil {
		err = errUnspecified
	}
	return &deadLetterError{err}
}
