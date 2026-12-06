package helper

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type failingWriter struct {
	failAfter int
	written   int
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.failAfter {
		rem := max(w.failAfter-w.written, 0)
		w.written += rem
		return rem, errors.New("write error")
	}
	w.written += len(p)
	return len(p), nil
}

func TestEscapePredefinedBytes_SingleAndMultiByte(t *testing.T) {
	plain := []byte("plain-id")
	if got := EscapePredefinedBytes(plain); string(got) != "plain-id" {
		t.Fatalf("unexpected plain result: %q", got)
	}
	if got := AppendEscapedPredefinedBytes([]byte("pre:"), plain); string(got) != "pre:plain-id" {
		t.Fatalf("unexpected append plain result: %q", got)
	}
	if got := AppendEscapedPredefinedBytes(nil, []byte(`a"b"`)); string(got) != `a\"b\"` {
		t.Fatalf("unexpected trailing quote escape: %q", got)
	}

	orig := EscapeBytes
	t.Cleanup(func() { EscapeBytes = orig })
	EscapeBytes = []byte{'"', '\\'}

	if got := EscapePredefinedBytes([]byte("clean")); string(got) != "clean" {
		t.Fatalf("unexpected multi-byte clean: %q", got)
	}
	if got := AppendEscapedPredefinedBytes([]byte("p:"), []byte(`a"b\c`)); string(got) != `p:a\"b\\c` {
		t.Fatalf("unexpected multi-byte escaped: %q", got)
	}
}

func TestMultiDimByteReader_Methods(t *testing.T) {
	r := NewMultiDimByteReader([][]byte{[]byte("hello"), {}, []byte(" world")})
	if r.Len() != 11 {
		t.Fatalf("Len = %d, want 11", r.Len())
	}

	buf := make([]byte, 2)
	n, err := r.Read(buf)
	if err != nil || n != 2 || string(buf) != "he" {
		t.Fatalf("Read = (%d, %q, %v)", n, buf, err)
	}
	if r.Len() != 9 {
		t.Fatalf("Len after partial Read = %d, want 9", r.Len())
	}

	var out bytes.Buffer
	written, err := r.WriteTo(&out)
	if err != nil || written != 9 || out.String() != "llo world" {
		t.Fatalf("WriteTo = (%d, %q, %v)", written, out.String(), err)
	}
	if r.Len() != 0 {
		t.Fatalf("Len at EOF = %d, want 0", r.Len())
	}
	if _, err := r.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	r.ResetPositions()
	if r.Len() != 11 {
		t.Fatalf("Len after ResetPositions = %d, want 11", r.Len())
	}

	fw := &failingWriter{failAfter: 3}
	written, err = r.WriteTo(fw)
	if err == nil || written != 3 {
		t.Fatalf("expected error after 3 bytes, got (%d, %v)", written, err)
	}
	if r.Len() != 8 {
		t.Fatalf("Len after partial failing WriteTo = %d, want 8", r.Len())
	}

	r.Reset([][]byte{[]byte("xy")})
	if r.Len() != 2 {
		t.Fatalf("Len after Reset = %d, want 2", r.Len())
	}

	empty := NewMultiDimByteReader([][]byte{{}})
	if _, err := empty.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF for empty inner slice, got %v", err)
	}
}

func TestUnsafeByte(t *testing.T) {
	if got := Byte("abc"); string(got) != "abc" {
		t.Fatalf("Byte = %q, want abc", got)
	}
	if got := Byte(""); len(got) != 0 {
		t.Fatalf("expected empty slice, got %q", got)
	}
}
