package subject

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	protonatsv1 "github.com/reisei231/protonats/proto/protonats/v1"
)

func TestTemplateSyntax(t *testing.T) {
	tpl, err := ParseTemplate("orders.{tenant_id}.{customer.id}.created")
	if err != nil {
		t.Fatal(err)
	}
	if tpl.Pattern() != "orders.*.*.created" || strings.Join(tpl.Parameters(), " ") != "tenant_id customer.id" {
		t.Errorf("%q %q", tpl.Pattern(), tpl.Parameters())
	}
	for _, s := range []string{"a.{", "a.{}", "a.{b", "a.b}", "a.{b}c", "a.x{b}", "a.{b..c}", "a.{b}.", "a..{b}", "a.*.{b}", "{b}.>", "a.{b c}", "$a.{b}", "a.{1b}"} {
		if _, err := ParseTemplate(s); err == nil {
			t.Errorf("%q must be invalid", s)
		}
	}
}

func TestTemplateFields(t *testing.T) {
	d := (&descriptorpb.FieldDescriptorProto{}).ProtoReflect().Descriptor()
	for path, ok := range map[string]bool{
		"name": true, "number": true, "label": true, "options.packed": true,
		"nope": false, "options": false, "options.uninterpreted_option": false, "name.x": false,
	} {
		tpl, err := ParseTemplate("a.{" + path + "}")
		if err != nil {
			t.Fatal(err)
		}
		if err := tpl.Check(d); (err == nil) != ok {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestTemplateExpand(t *testing.T) {
	tpl, err := ParseTemplate("a.{name}.{number}.{label}.{options.packed}")
	if err != nil {
		t.Fatal(err)
	}
	msg := func(name string) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name: &name, Number: proto.Int32(-4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Options: &descriptorpb.FieldOptions{Packed: proto.Bool(true)},
		}
	}
	if s, err := tpl.Expand(msg("Zürich-1")); err != nil || s != "a.Zürich-1.-4.LABEL_OPTIONAL.true" {
		t.Errorf("%q %v", s, err)
	}
	for _, v := range []string{"", ".", "a.b", "*", ">", "a>", "a b", "a\u00a0b", "a\n", "a\x00", "\xff", strings.Repeat("x", 2000)} {
		_, err := tpl.Expand(msg(v))
		if err == nil {
			t.Errorf("%q must be refused", v)
		} else if v == "a.b" && strings.Contains(err.Error(), v) {
			t.Error("the error repeats the value")
		}
	}
	for _, m := range []proto.Message{nil, (*descriptorpb.FieldDescriptorProto)(nil), &descriptorpb.FieldDescriptorProto{Name: proto.String("x")}, &protonatsv1.EventOptions{}} {
		if _, err := tpl.Expand(m); err == nil {
			t.Errorf("%T must be refused", m)
		}
	}
}
