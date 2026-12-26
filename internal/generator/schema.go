package generator

import (
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

type object = map[string]any

func clean(comment string) string { return strings.TrimSpace(comment) }

func describe(o object, d protoreflect.Descriptor) {
	if c := clean(d.ParentFile().SourceLocations().ByDescriptor(d).LeadingComments); c != "" {
		o["description"] = c
	}
}

// wellKnown lists messages with a special ProtoJSON form.
var wellKnown = map[protoreflect.FullName]object{
	"google.protobuf.Timestamp":   {"type": "string", "format": "date-time"},
	"google.protobuf.Duration":    {"type": "string", "pattern": `^-?[0-9]+(\.[0-9]+)?s$`},
	"google.protobuf.FieldMask":   {"type": "string"},
	"google.protobuf.Empty":       {"type": "object"},
	"google.protobuf.Struct":      {"type": "object"},
	"google.protobuf.ListValue":   {"type": "array"},
	"google.protobuf.Value":       {},
	"google.protobuf.Any":         {"type": "object", "required": []string{"@type"}, "properties": object{"@type": object{"type": "string"}}},
	"google.protobuf.BoolValue":   {"type": "boolean"},
	"google.protobuf.StringValue": {"type": "string"},
	"google.protobuf.BytesValue":  {"type": "string", "contentEncoding": "base64"},
	"google.protobuf.Int32Value":  {"type": "integer", "format": "int32"},
	"google.protobuf.UInt32Value": {"type": "integer", "format": "uint32"},
	"google.protobuf.Int64Value":  {"type": "string", "format": "int64"},
	"google.protobuf.UInt64Value": {"type": "string", "format": "uint64"},
	"google.protobuf.FloatValue":  {"type": "number", "format": "float"},
	"google.protobuf.DoubleValue": {"type": "number", "format": "double"},
}

// schemas collects JSON Schemas of the ProtoJSON mapping.
type schemas object

func (s schemas) ref(name protoreflect.FullName) object {
	return object{"$ref": "#/components/schemas/" + string(name)}
}

func (s schemas) message(d protoreflect.MessageDescriptor) object {
	name := string(d.FullName())
	if _, ok := s[name]; ok {
		return s.ref(d.FullName())
	}
	if w, ok := wellKnown[d.FullName()]; ok {
		s[name] = w
		return s.ref(d.FullName())
	}
	o := object{"type": "object"}
	s[name] = o // before the fields: the message may refer to itself
	describe(o, d)
	props := object{}
	for i := range d.Fields().Len() {
		f := d.Fields().Get(i)
		p := s.field(f)
		if c := f.ContainingOneof(); c != nil && !c.IsSynthetic() {
			p["x-protobuf-oneof"] = string(c.Name())
		}
		props[f.JSONName()] = p
	}
	if len(props) > 0 {
		o["properties"] = props
	}
	return s.ref(d.FullName())
}

func (s schemas) field(f protoreflect.FieldDescriptor) object {
	var o object
	switch {
	case f.IsMap():
		o = object{"type": "object", "additionalProperties": s.value(f.MapValue())}
	case f.IsList():
		o = object{"type": "array", "items": s.value(f)}
	default:
		o = s.value(f)
		if ref, ok := o["$ref"]; ok { // draft-07 ignores the siblings of $ref
			o = object{"allOf": []any{object{"$ref": ref}}}
		}
	}
	describe(o, f)
	return o
}

func (s schemas) value(f protoreflect.FieldDescriptor) object {
	switch f.Kind() {
	case protoreflect.BoolKind:
		return object{"type": "boolean"}
	case protoreflect.StringKind:
		return object{"type": "string"}
	case protoreflect.BytesKind:
		return object{"type": "string", "contentEncoding": "base64"}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return object{"type": "integer", "format": "int32"}
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return object{"type": "integer", "format": "uint32"}
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return object{"type": "string", "format": "int64"}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return object{"type": "string", "format": "uint64"}
	case protoreflect.FloatKind:
		return object{"type": "number", "format": "float"}
	case protoreflect.DoubleKind:
		return object{"type": "number", "format": "double"}
	case protoreflect.EnumKind:
		name := string(f.Enum().FullName())
		if _, ok := s[name]; !ok {
			var values []string
			for i := range f.Enum().Values().Len() {
				values = append(values, string(f.Enum().Values().Get(i).Name()))
			}
			o := object{"type": "string", "enum": values}
			describe(o, f.Enum())
			s[name] = o
		}
		return s.ref(f.Enum().FullName())
	default:
		return s.message(f.Message())
	}
}
