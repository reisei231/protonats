package status

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"google.golang.org/protobuf/types/known/emptypb"
)

func TestErrors(t *testing.T) {
	err := fmt.Errorf("outer: %w", Wrap(NotFound, io.EOF, "gone"))
	if !errors.Is(err, ErrNotFound) || errors.Is(err, ErrInternal) || !errors.Is(err, io.EOF) || CodeOf(err) != NotFound {
		t.Errorf("matching failed for %v", err)
	}
	if errors.Is(New(NotFound, "a"), New(NotFound, "b")) {
		t.Error("errors with different messages must not match")
	}
	if New(OK, "x").Code() != Unknown || New(99, "x").Code() != Unknown {
		t.Error("an error must not have an OK or undefined code")
	}
	for err, want := range map[error]Code{nil: OK, context.Canceled: Canceled, context.DeadlineExceeded: DeadlineExceeded, io.EOF: Unknown} {
		if got := CodeOf(err); got != want {
			t.Errorf("CodeOf(%v) = %v, want %v", err, got, want)
		}
	}
	if Public(nil) != nil {
		t.Error("Public(nil) must be nil")
	}
	if p := Public(errors.New("secret")); p.Code() != Internal || p.Message() != "internal error" {
		t.Errorf("Public leaks: %v", p.Message())
	}
	base := New(Aborted, "x")
	d, derr := base.WithDetails(&emptypb.Empty{})
	if derr != nil || len(d.Details()) != 1 || len(base.Details()) != 0 {
		t.Error("WithDetails must return a changed copy")
	}
	for c := OK; c <= Unauthenticated; c++ {
		if c.String() == "" || !c.Valid() {
			t.Errorf("code %d has no name", c)
		}
	}
}
