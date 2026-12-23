package subject

import "testing"

func TestValidate(t *testing.T) {
	for _, s := range []string{"a", "a.b", "a.*.c", "a.>", ">", "rpc.users.v1.UserService.GetUser"} {
		if err := Validate(s); err != nil {
			t.Errorf("%q: %v", s, err)
		}
	}
	for _, s := range []string{"", ".", "a.", "a..b", "a.>.b", "a b", "a\n", "$JS.API", "_INBOX.x", "a.{id}"} {
		if Validate(s) == nil {
			t.Errorf("%q must be invalid", s)
		}
	}
	if ValidateLiteral("a.*") == nil {
		t.Error("wildcard accepted as a literal")
	}
}

func TestCoversAndOverlap(t *testing.T) {
	for _, c := range []struct {
		a, b            string
		covers, overlap bool
	}{
		{"a.b", "a.b", true, true},
		{"a.*", "a.b", true, true},
		{"a.b", "a.*", false, true},
		{"a.>", "a.b.c", true, true},
		{"a.>", "a", false, false},
		{"a.*", "a.>", false, true},
		{"a.>", "a.>", true, true},
		{"a.>", "a.*.c", true, true},
		{"a.*.c", "a.b.*", false, true},
		{"a.b", "a.b.c", false, false},
		{"a.*.c", "a.b.d", false, false},
		{">", "x.y", true, true},
	} {
		if got := Covers(c.a, c.b); got != c.covers {
			t.Errorf("Covers(%q, %q) = %v", c.a, c.b, got)
		}
		if Overlap(c.a, c.b) != c.overlap || Overlap(c.b, c.a) != c.overlap {
			t.Errorf("Overlap(%q, %q) != %v", c.a, c.b, c.overlap)
		}
	}
}
