package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	"github.com/reisei231/protonats/internal/generator"
)

func bufError(what string, err error) error {
	var exit *exec.ExitError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, exec.ErrNotFound):
		return errors.New("buf is not installed or not in PATH, see https://buf.build/docs/installation")
	case errors.As(err, &exit):
		return fmt.Errorf("%s failed", what) // buf has printed the reason
	}
	return fmt.Errorf("%s: %w", what, err)
}

// load reads a descriptor set, or builds one with Buf.
func load(ctx context.Context, env Env, file, input string, paths []string) (*generator.Contract, error) {
	var raw []byte
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		raw = b
	} else {
		args := []string{"build", input, "-o", "-#format=binpb"}
		for _, p := range paths {
			args = append(args, "--path", p)
		}
		var out bytes.Buffer
		cmd := exec.CommandContext(ctx, "buf", args...)
		cmd.Stdout, cmd.Stderr, cmd.Env = &out, env.Stderr, env.Environ
		if err := cmd.Run(); err != nil {
			return nil, bufError("buf build", err)
		}
		raw = out.Bytes()
	}
	set := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(raw, set); err != nil {
		return nil, fmt.Errorf("read descriptor set: %w", err)
	}
	return contract(set)
}

func contract(set *descriptorpb.FileDescriptorSet) (*generator.Contract, error) {
	req := &pluginpb.CodeGeneratorRequest{ProtoFile: set.File}
	var params []string
	for _, f := range set.File {
		name := f.GetName()
		if !isImport(f) {
			req.FileToGenerate = append(req.FileToGenerate, name)
		}
		if f.GetOptions().GetGoPackage() == "" {
			// Buf's managed mode sets go_package only while generating.
			params = append(params, fmt.Sprintf("M%s=protonats.invalid/%s", name, path.Dir(name)))
		}
	}
	if len(req.FileToGenerate) == 0 {
		return nil, errors.New("the input has no .proto files")
	}
	req.Parameter = proto.String(strings.Join(params, ","))
	p, err := protogen.Options{}.New(req)
	if err != nil {
		return nil, err
	}
	return generator.Load(p)
}

// isImport reads the marker that Buf adds to the files of an image. A set made
// by protoc has no markers, so only well-known files are left out there.
func isImport(f *descriptorpb.FileDescriptorProto) bool {
	const bufExtension, isImportField = 8042, 1
	marked := false
	for b := f.ProtoReflect().GetUnknown(); len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			break
		}
		b = b[n:]
		if num != bufExtension || typ != protowire.BytesType {
			if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
				break
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(b)
		if n < 0 {
			break
		}
		b, marked = b[n:], true
		for len(v) > 0 {
			num, typ, n := protowire.ConsumeTag(v)
			if n < 0 {
				break
			}
			v = v[n:]
			if num == isImportField && typ == protowire.VarintType {
				x, _ := protowire.ConsumeVarint(v)
				return x != 0
			}
			if n = protowire.ConsumeFieldValue(num, typ, v); n < 0 {
				break
			}
			v = v[n:]
		}
	}
	return !marked && (strings.HasPrefix(f.GetName(), "google/protobuf/") || strings.HasPrefix(f.GetName(), "protonats/v1/"))
}
