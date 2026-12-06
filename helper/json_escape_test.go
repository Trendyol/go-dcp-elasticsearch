package helper

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"testing"
)

func TestAppendEscapedJSONString(t *testing.T) {
	cases := []struct {
		name string
		in   []byte
		want string
	}{
		{"plain_ascii", []byte("user-123_abc"), "user-123_abc"},
		{"quotes_and_backslash", []byte(`x\"tail\`), `x\\\"tail\\`},
		{"ndjson_injection", []byte("a\n{\"delete\":{}}\r\t\b\f"), `a\n{\"delete\":{}}\r\t\b\f`},
		{"control_bytes", []byte{0x00, 0x01, 0x1f}, `\u0000\u0001\u001f`},
		{"line_separators", []byte("a\u2028b\u2029c"), `a\u2028b\u2029c`},
		{"invalid_utf8", []byte{0xff, 'a', 0xfe}, `\ufffda\ufffd`},
		{"valid_utf8", []byte("merhaba-üğişöç"), "merhaba-üğişöç"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := string(AppendEscapedJSONString(nil, tc.in))
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			wrapped := append(append([]byte{'"'}, got...), '"')
			var decoded string
			if err := json.Unmarshal(wrapped, &decoded); err != nil {
				t.Fatalf("result %s is not valid JSON string: %v", wrapped, err)
			}
			if bytes.ContainsAny(wrapped, "\r\n") {
				t.Fatalf("result contains raw newline: %q", wrapped)
			}
		})
	}
}

type stubWriter struct {
	fn func(p []byte) (int, error)
}

func (s stubWriter) Write(p []byte) (int, error) { return s.fn(p) }

func TestMultiDimByteReader_EdgeCases(t *testing.T) {
	// Empty inner slices must not cause premature EOF.
	r := NewMultiDimByteReader([][]byte{{}, []byte("hello"), {}, {}, []byte(" world"), {}})
	if r.Len() != 11 {
		t.Fatalf("Len() = %d, want 11", r.Len())
	}
	// len(b) == 0 returns (0, nil) while unread bytes remain.
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Fatalf("Read(nil) = (%d, %v), want (0, nil)", n, err)
	}
	all, err := io.ReadAll(r)
	if err != nil || string(all) != "hello world" {
		t.Fatalf("ReadAll = (%q, %v), want (%q, nil)", all, err, "hello world")
	}

	// Only empty slices returns EOF.
	empty := NewMultiDimByteReader([][]byte{{}, {}})
	if n, err := empty.Read(make([]byte, 4)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("empty Read = (%d, %v), want (0, EOF)", n, err)
	}

	// Nil receiver guards.
	var nilR *MultiDimByteReader
	if n, err := nilR.Read(make([]byte, 4)); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("nil Read = (%d, %v)", n, err)
	}
	if nilR.Len() != 0 {
		t.Fatalf("nil Len = %d", nilR.Len())
	}
	if n, err := nilR.WriteTo(io.Discard); n != 0 || err != nil {
		t.Fatalf("nil WriteTo = (%d, %v)", n, err)
	}
	nilR.Reset(nil)
	nilR.ResetPositions()

	// WriteTo nil writer error.
	r2 := NewMultiDimByteReader([][]byte{[]byte("abc")})
	if _, err := r2.WriteTo(nil); err == nil {
		t.Fatal("expected error for nil writer")
	}

	// WriteTo short write without error returns io.ErrShortWrite and preserves remaining bytes.
	r3 := NewMultiDimByteReader([][]byte{[]byte("abcdef")})
	written, err := r3.WriteTo(stubWriter{fn: func(_ []byte) (int, error) { return 2, nil }})
	if written != 2 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short WriteTo = (%d, %v), want (2, ErrShortWrite)", written, err)
	}
	rest, _ := io.ReadAll(r3)
	if string(rest) != "cdef" {
		t.Fatalf("remaining bytes = %q, want cdef", rest)
	}

	// WriteTo returning n == len(chunk) with error advances to next slice cleanly.
	boom := errors.New("boom")
	r4 := NewMultiDimByteReader([][]byte{[]byte("ab"), []byte("cd")})
	written, err = r4.WriteTo(stubWriter{fn: func(p []byte) (int, error) { return len(p), boom }})
	if written != 2 || !errors.Is(err, boom) {
		t.Fatalf("boundary error WriteTo = (%d, %v)", written, err)
	}
	rest, err = io.ReadAll(r4)
	if err != nil || string(rest) != "cd" {
		t.Fatalf("after boundary error ReadAll = (%q, %v), want cd", rest, err)
	}

	// WriteTo out-of-range n is clamped without panicking.
	r5 := NewMultiDimByteReader([][]byte{[]byte("xy")})
	_, _ = r5.WriteTo(stubWriter{fn: func(_ []byte) (int, error) { return 999, boom }})
	if r5.Len() != 0 {
		t.Fatalf("expected Len=0 after clamped write, got %d", r5.Len())
	}
}

func FuzzAppendEscapedJSONString(f *testing.F) {
	for _, seed := range [][]byte{
		[]byte("user-123"),
		[]byte("a\"b\\c\nd\re\tf"),
		{0x00, 0x01, 0x1f, 0xff, 0xfe},
		[]byte("a\u2028b\u2029c"),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		escaped := AppendEscapedJSONString(nil, in)
		wrapped := make([]byte, 0, len(escaped)+2)
		wrapped = append(wrapped, '"')
		wrapped = append(wrapped, escaped...)
		wrapped = append(wrapped, '"')
		if bytes.ContainsAny(wrapped, "\r\n") {
			t.Fatalf("raw newline in escaped output: %q", wrapped)
		}
		var decoded string
		if err := json.Unmarshal(wrapped, &decoded); err != nil {
			t.Fatalf("invalid JSON string produced for %x: %v (%q)", in, err, wrapped)
		}
	})
}
