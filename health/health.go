// Package health reports whether a process is alive and ready, for example to
// Kubernetes probes. *protonats.App implements Checker.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"
)

// Checker is something with a state.
type Checker interface {
	// Live returns an error when only a restart can help.
	Live() error
	// Ready returns an error while the process should not get work.
	Ready(ctx context.Context) error
}

// Check is an additional readiness condition, for example a database ping.
type Check func(ctx context.Context) error

// Option configures Handler.
type Option func(*handler)

// WithCheck adds a readiness check. Its error text is not shown to clients.
func WithCheck(name string, c Check) Option {
	return func(h *handler) { h.checks[name] = c }
}

// WithTimeout limits one readiness request. The default is 2s.
func WithTimeout(d time.Duration) Option {
	return func(h *handler) { h.timeout = d }
}

// WithErrorHandler receives the errors of failed checks, because responses do
// not contain them.
func WithErrorHandler(f func(ctx context.Context, name string, err error)) Option {
	return func(h *handler) { h.report = f }
}

type handler struct {
	app     Checker
	checks  map[string]Check
	timeout time.Duration
	report  func(context.Context, string, error)
}

// Handler serves GET /livez and GET /readyz with status 200 or 503. The body
// lists the checks by name, without error texts, which may be sensitive.
func Handler(app Checker, opts ...Option) http.Handler {
	h := &handler{app: app, checks: map[string]Check{}, timeout: 2 * time.Second, report: func(context.Context, string, error) {}}
	for _, o := range opts {
		o(h)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) {
		h.write(w, r, map[string]Check{"app": func(context.Context) error { return app.Live() }})
	})
	ready := map[string]Check{"app": app.Ready}
	for name, c := range h.checks {
		ready[name] = c
	}
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) { h.write(w, r, ready) })
	return mux
}

type result struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
}

func (h *handler) write(w http.ResponseWriter, r *http.Request, checks map[string]Check) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		out = struct {
			OK     bool     `json:"ok"`
			Checks []result `json:"checks"`
		}{OK: true}
	)
	for name, check := range checks {
		wg.Go(func() {
			err := check(ctx)
			if err != nil {
				h.report(ctx, name, err)
			}
			mu.Lock()
			defer mu.Unlock()
			out.OK = out.OK && err == nil
			out.Checks = append(out.Checks, result{name, err == nil})
		})
	}
	wg.Wait()
	sort.Slice(out.Checks, func(i, j int) bool { return out.Checks[i].Name < out.Checks[j].Name })
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if !out.OK {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(out)
}
