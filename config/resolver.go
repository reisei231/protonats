package config

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
)

// EnvPrefix starts every environment variable read by this package.
const EnvPrefix = "PROTONATS_"

// Known lists the services a process uses. It is the reference for detecting
// misspelled names.
type Known map[string]*KnownService

// KnownService lists protobuf method names by role.
type KnownService struct {
	Methods   []string
	Consumers []string
}

// AddMethod records an RPC method. A nil Known is allocated by the caller.
func (k Known) AddMethod(service, method string) {
	s := k.service(service)
	if !slices.Contains(s.Methods, method) {
		s.Methods = append(s.Methods, method)
	}
}

// AddConsumer records an event consumer.
func (k Known) AddConsumer(service, method string) {
	s := k.service(service)
	if !slices.Contains(s.Consumers, method) {
		s.Consumers = append(s.Consumers, method)
	}
}

func (k Known) service(name string) *KnownService {
	if k[name] == nil {
		k[name] = &KnownService{}
	}
	return k[name]
}

// Resolver combines the sources above the protobuf options. A nil *Resolver
// has no sources and returns its inputs.
type Resolver struct {
	files []*Config
	env   map[string]string
	code  []*Config
}

// NewResolver returns an empty resolver.
func NewResolver() *Resolver { return &Resolver{} }

// AddFile adds a YAML source. A later file overrides an earlier one.
func (r *Resolver) AddFile(c *Config) *Resolver {
	r.files = append(r.files, c)
	return r
}

// AddEnv adds the environment, normally os.Environ(). Only variables that
// start with EnvPrefix are kept.
func (r *Resolver) AddEnv(environ []string) *Resolver {
	if r.env == nil {
		r.env = map[string]string{}
	}
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, EnvPrefix) {
			r.env[k] = v
		}
	}
	return r
}

// AddCode adds settings made in Go code, the highest priority.
func (r *Resolver) AddCode(c *Config) *Resolver {
	r.code = append(r.code, c)
	return r
}

// EnvKey returns the variable name for a path of configuration keys. Each
// element is upper-cased, everything except letters and digits becomes "_", and
// elements are joined with "__".
func EnvKey(path ...string) string {
	parts := make([]string, len(path))
	for i, p := range path {
		parts[i] = strings.Map(func(c rune) rune {
			switch {
			case c >= 'a' && c <= 'z':
				return c - 'a' + 'A'
			case c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
				return c
			}
			return '_'
		}, p)
	}
	return EnvPrefix + strings.Join(parts, "__")
}

// merge copies the set scalar and list fields of src over dst.
func merge[T any](dst *T, src T) {
	d, s := reflect.ValueOf(dst).Elem(), reflect.ValueOf(src)
	for i := range s.NumField() {
		if f := s.Field(i); f.Kind() != reflect.Struct && f.Kind() != reflect.Map && !f.IsNil() {
			d.Field(i).Set(f)
		}
	}
}

// fromEnv reads the scalar and list fields of T below path.
func fromEnv[T any](r *Resolver, path ...string) (T, error) {
	var out T
	v := reflect.ValueOf(&out).Elem()
	for i := range v.NumField() {
		f := v.Field(i)
		if f.Kind() == reflect.Struct || f.Kind() == reflect.Map {
			continue
		}
		key := EnvKey(append(slices.Clone(path), v.Type().Field(i).Tag.Get("cfg"))...)
		s, ok := r.env[key]
		if !ok {
			continue
		}
		var err error
		if f.Kind() == reflect.Slice {
			var items []string
			if s != "" {
				items = strings.Split(s, ",")
			}
			err = setList(f, items)
		} else {
			err = setScalar(f, s)
		}
		if err != nil {
			return out, fmt.Errorf("config: %s: %w", key, err)
		}
	}
	return out, nil
}

// layers calls yield for every source in priority order. env is nil for file
// and code sources.
func (r *Resolver) layers(file func(*Config), env func() error) error {
	if r == nil {
		return nil
	}
	for _, c := range r.files {
		file(c)
	}
	if err := env(); err != nil {
		return err
	}
	for _, c := range r.code {
		file(c)
	}
	return nil
}

// Global returns the settings outside of services.
func (r *Resolver) Global() (Config, error) {
	var out Config
	err := r.layers(func(c *Config) {
		merge(&out, *c)
		merge(&out.Topology, c.Topology)
		merge(&out.Server, c.Server)
	}, func() error {
		c, err := fromEnv[Config](r)
		if err != nil {
			return err
		}
		t, err := fromEnv[Topology](r, "topology")
		if err != nil {
			return err
		}
		s, err := fromEnv[Server](r, "server")
		if err != nil {
			return err
		}
		merge(&out, c)
		merge(&out.Topology, t)
		merge(&out.Server, s)
		return nil
	})
	return out, err
}

// Service resolves the settings of a service itself. base comes from protobuf.
func (r *Resolver) Service(name string, base Service) (Service, error) {
	out := base
	err := r.layers(func(c *Config) { merge(&out, c.Services[name]) }, func() error {
		s, err := fromEnv[Service](r, "services", name)
		merge(&out, s)
		return err
	})
	return out, err
}

// Method resolves an RPC method. base comes from protobuf, with the protobuf
// service defaults already applied.
func (r *Resolver) Method(service, method string, base Method) (Method, error) {
	return r.method(service, method, base, true)
}

// StreamMethod is like Method, but ignores service-wide timeouts, which are
// meant for unary methods.
func (r *Resolver) StreamMethod(service, method string, base Method) (Method, error) {
	return r.method(service, method, base, false)
}

func (r *Resolver) method(service, method string, base Method, unary bool) (Method, error) {
	out := base
	apply := func(s Service, m Method) {
		merge(&out, Method{QueueGroup: s.QueueGroup})
		if unary {
			merge(&out, Method{Timeout: s.Timeout})
		}
		merge(&out, m)
	}
	err := r.layers(func(c *Config) {
		s := c.Services[service]
		apply(s, s.Methods[method])
	}, func() error {
		s, err := fromEnv[Service](r, "services", service)
		if err != nil {
			return err
		}
		m, err := fromEnv[Method](r, "services", service, "methods", method)
		apply(s, m)
		return err
	})
	return out, err
}

// Consumer resolves an event consumer. The service-wide queue group is applied
// to Core consumers only.
func (r *Resolver) Consumer(service, method string, core bool, base Consumer) (Consumer, error) {
	out := base
	apply := func(s Service, c Consumer) {
		if core {
			merge(&out, Consumer{QueueGroup: s.QueueGroup})
		}
		merge(&out, c)
	}
	if service == "" {
		return out, nil
	}
	err := r.layers(func(c *Config) {
		s := c.Services[service]
		apply(s, s.Consumers[method])
	}, func() error {
		s, err := fromEnv[Service](r, "services", service)
		if err != nil {
			return err
		}
		c, err := fromEnv[Consumer](r, "services", service, "consumers", method)
		apply(s, c)
		return err
	})
	return out, err
}

func keysOf[T any](set map[string]string, owner string, path ...string) error {
	t := reflect.TypeFor[T]()
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Type.Kind() == reflect.Struct || f.Type.Kind() == reflect.Map {
			continue
		}
		full := append(slices.Clone(path), f.Tag.Get("cfg"))
		key, name := EnvKey(full...), strings.Join(full, ".")
		if other, ok := set[key]; ok && other != name {
			return fmt.Errorf("config: %s is ambiguous: it means both %s and %s (%s)", key, other, name, owner)
		}
		set[key] = name
	}
	return nil
}

// Check reports names that no registered service has, and environment
// variables that are unknown or ambiguous.
func (r *Resolver) Check(known Known) error {
	if r == nil {
		return nil
	}
	var errs []error
	for _, c := range slices.Concat(r.files, r.code) {
		for name, s := range c.Services {
			k := known[name]
			if k == nil {
				errs = append(errs, fmt.Errorf("config: unknown service %q", name))
				continue
			}
			for m := range s.Methods {
				if !slices.Contains(k.Methods, m) {
					errs = append(errs, fmt.Errorf("config: service %s has no RPC method %q", name, m))
				}
			}
			for m := range s.Consumers {
				if !slices.Contains(k.Consumers, m) {
					errs = append(errs, fmt.Errorf("config: service %s has no consumer %q", name, m))
				}
			}
		}
	}
	if len(r.env) > 0 {
		errs = append(errs, r.checkEnv(known)...)
	}
	sort.Slice(errs, func(i, j int) bool { return errs[i].Error() < errs[j].Error() })
	return errors.Join(errs...)
}

func (r *Resolver) checkEnv(known Known) []error {
	var errs []error
	set := map[string]string{}
	add := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	add(keysOf[Config](set, "global"))
	add(keysOf[Topology](set, "global", "topology"))
	add(keysOf[Server](set, "global", "server"))
	names := make([]string, 0, len(known))
	for name := range known {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		add(keysOf[Service](set, name, "services", name))
		for _, m := range known[name].Methods {
			add(keysOf[Method](set, name, "services", name, "methods", m))
		}
		for _, m := range known[name].Consumers {
			add(keysOf[Consumer](set, name, "services", name, "consumers", m))
		}
	}
	for k := range r.env {
		if _, ok := set[k]; !ok {
			errs = append(errs, fmt.Errorf("config: unknown environment variable %s", k))
		}
	}
	return errs
}
