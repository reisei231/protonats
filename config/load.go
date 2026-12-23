package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Load reads a YAML file. Unknown keys and malformed values are errors.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	c, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse reads a YAML document whose only top-level key is "protonats".
func Parse(b []byte) (*Config, error) {
	dec := yaml.NewDecoder(bytes.NewReader(b))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return &Config{}, nil
		}
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("config: only one YAML document is allowed")
	}
	var root struct {
		Protonats Config `cfg:"protonats"`
	}
	if err := decode(doc.Content[0], reflect.ValueOf(&root).Elem(), ""); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return &root.Protonats, nil
}

func decode(n *yaml.Node, v reflect.Value, path string) error {
	if n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	fail := func(format string, args ...any) error {
		return fmt.Errorf("line %d: %s: %s", n.Line, strings.TrimPrefix(path, "."), fmt.Sprintf(format, args...))
	}
	if n.Kind == yaml.ScalarNode && n.Tag == "!!null" {
		return nil // "key:" without a value leaves the setting unset
	}
	switch v.Kind() {
	case reflect.Struct, reflect.Map:
		if n.Kind != yaml.MappingNode {
			return fail("expected a mapping")
		}
		if v.Kind() == reflect.Map {
			v.Set(reflect.MakeMap(v.Type()))
		}
		seen := map[string]bool{}
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i].Value
			sub := path + "." + key
			if seen[key] {
				return fail("duplicate key %q", key)
			}
			seen[key] = true
			if v.Kind() == reflect.Map {
				e := reflect.New(v.Type().Elem()).Elem()
				if err := decode(n.Content[i+1], e, sub); err != nil {
					return err
				}
				v.SetMapIndex(reflect.ValueOf(key), e)
				continue
			}
			f, ok := field(v, key)
			if !ok {
				return fmt.Errorf("line %d: unknown key %q", n.Content[i].Line, strings.TrimPrefix(sub, "."))
			}
			if err := decode(n.Content[i+1], f, sub); err != nil {
				return err
			}
		}
		return nil
	case reflect.Slice:
		if n.Kind != yaml.SequenceNode {
			return fail("expected a list")
		}
		items := make([]string, len(n.Content))
		for i, c := range n.Content {
			items[i] = c.Value
		}
		if err := setList(v, items); err != nil {
			return fail("%v", err)
		}
		return nil
	default:
		if n.Kind != yaml.ScalarNode {
			return fail("expected a single value")
		}
		if err := setScalar(v, n.Value); err != nil {
			return fail("%v", err)
		}
		return nil
	}
}

func field(v reflect.Value, key string) (reflect.Value, bool) {
	for i := range v.NumField() {
		if v.Type().Field(i).Tag.Get("cfg") == key {
			return v.Field(i), true
		}
	}
	return reflect.Value{}, false
}

// setScalar parses s into a pointer field. YAML and ENV share it. Error texts
// do not repeat the value, which may be a secret.
func setScalar(v reflect.Value, s string) error {
	p := reflect.New(v.Type().Elem())
	switch x := p.Interface().(type) {
	case *string:
		*x = s
	case *int:
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return errors.New("expected an integer")
		}
		*x = int(n)
	case *time.Duration:
		d, err := parseDuration(s)
		if err != nil {
			return err
		}
		*x = d
	default:
		panic("config: unsupported field type " + v.Type().String())
	}
	v.Set(p)
	return nil
}

func setList(v reflect.Value, items []string) error {
	out := make([]time.Duration, 0, len(items))
	for _, s := range items {
		d, err := parseDuration(strings.TrimSpace(s))
		if err != nil {
			return err
		}
		out = append(out, d)
	}
	v.Set(reflect.ValueOf(out))
	return nil
}

func parseDuration(s string) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, errors.New(`expected a duration with a unit, for example "3s" or "250ms"`)
	}
	return d, nil
}
