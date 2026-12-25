// Package subject validates and compares NATS subjects.
package subject

import (
	"errors"
	"fmt"
	"strings"
)

// Validate checks a subject that may contain wildcards.
func Validate(s string) error {
	if s == "" {
		return errors.New("subject is empty")
	}
	if strings.ContainsAny(s, "{}") {
		return fmt.Errorf("subject %q is a template; only the subject of an event may have field references, subscribe with wildcards", s)
	}
	for _, r := range s {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("subject %q contains whitespace or control characters", s)
		}
	}
	tokens := strings.Split(s, ".")
	for i, t := range tokens {
		switch {
		case t == "":
			return fmt.Errorf("subject %q has an empty token", s)
		case t == ">" && i != len(tokens)-1:
			return fmt.Errorf("subject %q: '>' is allowed only at the end", s)
		}
	}
	if strings.HasPrefix(s, "$") || tokens[0] == "_INBOX" {
		return fmt.Errorf("subject %q is reserved by NATS", s)
	}
	return nil
}

// ValidateLiteral checks a subject used for publishing or RPC.
func ValidateLiteral(s string) error {
	if err := Validate(s); err != nil {
		return err
	}
	if HasWildcard(s) {
		return fmt.Errorf("subject %q must not contain wildcards", s)
	}
	return nil
}

// HasWildcard reports whether s has a '*' or '>' token.
func HasWildcard(s string) bool {
	for t := range strings.SplitSeq(s, ".") {
		if t == "*" || t == ">" {
			return true
		}
	}
	return false
}

// Covers reports whether every subject matched by sub is matched by super.
func Covers(super, sub string) bool {
	a, b := strings.Split(super, "."), strings.Split(sub, ".")
	for i, t := range a {
		if t == ">" {
			return i < len(b)
		}
		if i >= len(b) || b[i] == ">" || t != "*" && t != b[i] {
			return false
		}
	}
	return len(a) == len(b)
}

// CoveredBy reports whether one of supers covers sub.
func CoveredBy(supers []string, sub string) bool {
	for _, s := range supers {
		if Covers(s, sub) {
			return true
		}
	}
	return false
}

// Overlap reports whether some subject is matched by both a and b.
func Overlap(a, b string) bool {
	x, y := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; ; i++ {
		if i == len(x) || i == len(y) {
			return len(x) == len(y)
		}
		if x[i] == ">" || y[i] == ">" {
			return true
		}
		if x[i] != "*" && y[i] != "*" && x[i] != y[i] {
			return false
		}
	}
}

// ValidateName checks a stream, durable or queue group name.
func ValidateName(kind, s string) error {
	if s == "" {
		return fmt.Errorf("%s name is empty", kind)
	}
	for _, r := range s {
		if r <= ' ' || r == 0x7f || strings.ContainsRune(".*>/\\", r) {
			return fmt.Errorf("%s name %q contains a forbidden character", kind, s)
		}
	}
	return nil
}

// ValidateQueue checks a queue group, which may contain dots.
func ValidateQueue(s string) error {
	for _, r := range s {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("queue group %q contains whitespace or control characters", s)
		}
	}
	return nil
}
