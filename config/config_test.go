package config

import (
	"strings"
	"testing"
	"time"
)

const sample = `
protonats:
  server: {concurrency: 100}
  services:
    billing.v1.BillingService:
      timeout: 9s
      queue_group: ""
      methods:
        GetInvoice: {max_attempts: 2}
      consumers:
        ProcessOrder:
          concurrency: 0
          backoff: [1s, 5s]
`

const svc = "billing.v1.BillingService"

func TestPrecedence(t *testing.T) {
	file, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	r := NewResolver().AddFile(file).AddEnv([]string{
		"PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__METHODS__GETINVOICE__MAX_ATTEMPTS=4",
		"PROTONATS_SERVICES__BILLING_V1_BILLINGSERVICE__CONSUMERS__PROCESSORDER__BACKOFF=",
		"HOME=/ignored",
	})
	proto := 3 * time.Second
	m, err := r.Method(svc, "GetInvoice", Method{Timeout: &proto})
	if err != nil {
		t.Fatal(err)
	}
	if *m.Timeout != 9*time.Second {
		t.Errorf("YAML service timeout must override a protobuf method timeout, got %v", *m.Timeout)
	}
	if *m.MaxAttempts != 4 {
		t.Errorf("max_attempts = %d, want the ENV value", *m.MaxAttempts)
	}
	if m.QueueGroup == nil || *m.QueueGroup != "" {
		t.Error("explicit empty queue group was lost")
	}
	c, err := r.Consumer(svc, "ProcessOrder", false, Consumer{})
	if err != nil {
		t.Fatal(err)
	}
	if c.Concurrency == nil || *c.Concurrency != 0 {
		t.Error("explicit zero was lost")
	}
	if c.Backoff == nil || len(c.Backoff) != 0 {
		t.Errorf("empty ENV list must clear the YAML list, got %v", c.Backoff)
	}
	if c.QueueGroup != nil {
		t.Error("service queue group must not reach a JetStream consumer")
	}
	seven := 7
	r.AddCode(&Config{Services: map[string]Service{svc: {Methods: map[string]Method{"GetInvoice": {MaxAttempts: &seven}}}}})
	if m, _ = r.Method(svc, "GetInvoice", Method{}); *m.MaxAttempts != 7 {
		t.Error("Go options must override ENV")
	}
	known := Known{}
	known.AddMethod(svc, "GetInvoice")
	known.AddConsumer(svc, "ProcessOrder")
	if err := r.Check(known); err != nil {
		t.Error(err)
	}
}

func TestParseErrors(t *testing.T) {
	for in, want := range map[string]string{
		"protonats: {servr: {}}":                          `unknown key "protonats.servr"`,
		"protonats: {shutdown_timeout: 5}":                "expected a duration",
		"protonats: {server: {concurrency: many}}":        "expected an integer",
		"protonats: {server: 3}":                          "expected a mapping",
		"other: 1":                                        `unknown key "other"`,
		"protonats: {}\n---\nprotonats: {}":               "only one YAML document",
		"protonats:\n  url: a\n  url: b":                  "duplicate key",
		"protonats: {services: {a: {timeout: [1s, 2s]}}}": "expected a single value",
	} {
		_, err := Parse([]byte(in))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) = %v, want %q", in, err, want)
		}
	}
	if _, err := Parse(nil); err != nil {
		t.Errorf("empty file: %v", err)
	}
}

func TestCheck(t *testing.T) {
	known := Known{}
	known.AddMethod("a.b_c.S", "M")
	known.AddMethod("a.b.c.S", "M")
	err := NewResolver().AddEnv([]string{"PROTONATS_URL=x"}).Check(known)
	if err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("collision not reported: %v", err)
	}
	err = NewResolver().AddEnv([]string{"PROTONATS_SERVER__CONCURENCY=1"}).Check(Known{})
	if err == nil || !strings.Contains(err.Error(), "unknown environment variable") {
		t.Errorf("typo not reported: %v", err)
	}
	err = NewResolver().AddFile(&Config{Services: map[string]Service{"x.Y": {}}}).Check(Known{})
	if err == nil || !strings.Contains(err.Error(), `unknown service "x.Y"`) {
		t.Errorf("unknown service not reported: %v", err)
	}
	_, err = NewResolver().AddEnv([]string{"PROTONATS_SERVER__CONCURRENCY=secret"}).Global()
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("bad value must be reported without repeating it: %v", err)
	}
}

// A service-wide timeout is meant for unary calls and must not end streams.
func TestStreamMethodTimeout(t *testing.T) {
	r := NewResolver().AddCode(&Config{Services: map[string]Service{"s": {
		Timeout: new(time.Second), QueueGroup: new("q"), Methods: map[string]Method{"Own": {Timeout: new(time.Minute)}},
	}}})
	for method, want := range map[string]time.Duration{"Other": 0, "Own": time.Minute} {
		m, err := r.StreamMethod("s", method, Method{})
		if err != nil || Or(m.Timeout, 0) != want || Or(m.QueueGroup, "") != "q" {
			t.Errorf("%s: %+v %v", method, m, err)
		}
	}
	if m, _ := r.Method("s", "Other", Method{}); Or(m.Timeout, 0) != time.Second {
		t.Error("unary methods must keep the service timeout")
	}
}
