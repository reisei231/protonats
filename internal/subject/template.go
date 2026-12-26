package subject

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// MaxLength limits an expanded subject. The server closes the connection when a
// protocol line exceeds its max_control_line, 4096 bytes by default.
const MaxLength = 1024

// Template is a subject with field references, such as
// orders.{tenant_id}.{customer.id}.created. A reference takes a whole token.
type Template struct {
	source string
	tokens []token
}

type token struct {
	literal string
	path    []string // nil for a literal
}

// IsTemplate reports whether s contains a field reference.
func IsTemplate(s string) bool { return strings.ContainsAny(s, "{}") }

// ParseTemplate checks the syntax of s, not the field paths.
func ParseTemplate(s string) (*Template, error) {
	t := &Template{source: s}
	for rest, more := s, true; more; {
		var tok string
		if strings.HasPrefix(rest, "{") {
			end := strings.IndexByte(rest, '}')
			if end < 0 {
				return nil, fmt.Errorf("subject %q has an unclosed '{'", s)
			}
			tok, rest = rest[1:end], rest[end+1:]
			path := strings.Split(tok, ".")
			for _, name := range path {
				if !protoreflect.Name(name).IsValid() {
					return nil, fmt.Errorf("subject %q: %q is not a field path", s, tok)
				}
			}
			t.tokens = append(t.tokens, token{path: path})
			if rest != "" && rest[0] != '.' {
				return nil, fmt.Errorf("subject %q: {%s} must be a whole token", s, tok)
			}
			more = rest != ""
			rest = strings.TrimPrefix(rest, ".")
			continue
		}
		tok, rest, more = strings.Cut(rest, ".")
		if strings.ContainsAny(tok, "{}") {
			return nil, fmt.Errorf("subject %q: a field reference must be a whole token", s)
		}
		t.tokens = append(t.tokens, token{literal: tok})
	}
	for _, tok := range t.tokens {
		if tok.literal == "*" || tok.literal == ">" {
			return nil, fmt.Errorf("subject %q must not contain wildcards", s)
		}
	}
	if err := Validate(t.Pattern()); err != nil {
		return nil, fmt.Errorf("subject %q: %w", s, err)
	}
	return t, nil
}

// String returns the source of the template.
func (t *Template) String() string { return t.source }

// Pattern returns the wildcard subject that matches every expansion.
func (t *Template) Pattern() string {
	out := make([]string, len(t.tokens))
	for i, tok := range t.tokens {
		if out[i] = tok.literal; tok.path != nil {
			out[i] = "*"
		}
	}
	return strings.Join(out, ".")
}

// Parameters returns the field paths in order of appearance.
func (t *Template) Parameters() []string {
	var out []string
	for _, tok := range t.tokens {
		if tok.path != nil {
			out = append(out, strings.Join(tok.path, "."))
		}
	}
	return out
}

// Rename returns the source with other names in the references.
func (t *Template) Rename(names map[string]string) string {
	out := make([]string, len(t.tokens))
	for i, tok := range t.tokens {
		if out[i] = tok.literal; tok.path != nil {
			out[i] = "{" + names[strings.Join(tok.path, ".")] + "}"
		}
	}
	return strings.Join(out, ".")
}

// Check resolves the field paths in d.
func (t *Template) Check(d protoreflect.MessageDescriptor) error {
	var errs []error
	for _, tok := range t.tokens {
		if tok.path != nil {
			_, err := resolve(d, tok.path)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func resolve(d protoreflect.MessageDescriptor, path []string) ([]protoreflect.FieldDescriptor, error) {
	var out []protoreflect.FieldDescriptor
	name := strings.Join(path, ".")
	for i, p := range path {
		f := d.Fields().ByName(protoreflect.Name(p))
		if f == nil {
			return nil, fmt.Errorf("subject parameter {%s}: %s has no field %s", name, d.FullName(), p)
		}
		if f.IsList() || f.IsMap() {
			return nil, fmt.Errorf("subject parameter {%s}: %s is repeated", name, p)
		}
		out = append(out, f)
		if i < len(path)-1 {
			if d = f.Message(); d == nil {
				return nil, fmt.Errorf("subject parameter {%s}: %s is not a message", name, p)
			}
			continue
		}
		switch f.Kind() {
		case protoreflect.MessageKind, protoreflect.GroupKind, protoreflect.BytesKind, protoreflect.FloatKind, protoreflect.DoubleKind:
			return nil, fmt.Errorf("subject parameter {%s} has type %s; use a string, integer, bool or enum field", name, f.Kind())
		}
	}
	return out, nil
}

// Expand builds the subject of m. The error names the field, never its value.
func (t *Template) Expand(m proto.Message) (string, error) {
	if m == nil || !m.ProtoReflect().IsValid() {
		return "", errors.New("message is nil")
	}
	out := make([]string, len(t.tokens))
	for i, tok := range t.tokens {
		if tok.path == nil {
			out[i] = tok.literal
			continue
		}
		v, err := value(m.ProtoReflect(), tok.path)
		if err != nil {
			return "", err
		}
		out[i] = v
	}
	s := strings.Join(out, ".")
	if len(s) > MaxLength {
		return "", fmt.Errorf("the subject for %q is longer than %d bytes", t.source, MaxLength)
	}
	return s, ValidateLiteral(s)
}

func value(m protoreflect.Message, path []string) (string, error) {
	fields, err := resolve(m.Descriptor(), path)
	if err != nil {
		return "", err
	}
	fail := func(what string) (string, error) {
		return "", fmt.Errorf("subject parameter {%s} %s", strings.Join(path, "."), what)
	}
	last := len(fields) - 1
	for _, f := range fields[:last] {
		if !m.Has(f) {
			return fail("is not set")
		}
		m = m.Get(f).Message()
	}
	f := fields[last]
	if f.HasPresence() && !m.Has(f) {
		return fail("is not set")
	}
	v := m.Get(f)
	switch f.Kind() {
	case protoreflect.StringKind:
		s := v.String()
		if s == "" {
			return fail("is empty")
		}
		for _, r := range s {
			if strings.ContainsRune(".*>", r) || r == unicode.ReplacementChar || unicode.IsSpace(r) || unicode.IsControl(r) {
				return fail("contains a dot, a wildcard, whitespace or a control character")
			}
		}
		return s, nil
	case protoreflect.BoolKind:
		return strconv.FormatBool(v.Bool()), nil
	case protoreflect.EnumKind:
		e := f.Enum().Values().ByNumber(v.Enum())
		if e == nil {
			return fail("has an unknown enum value")
		}
		return string(e.Name()), nil
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind, protoreflect.Fixed32Kind, protoreflect.Fixed64Kind:
		return strconv.FormatUint(v.Uint(), 10), nil
	default: // resolve has excluded everything but signed integers
		return strconv.FormatInt(v.Int(), 10), nil
	}
}
