package helper

import (
	"unsafe"
)

// Byte returns a zero-copy byte slice view over s.
// Callers MUST treat the returned slice as strictly read-only; mutating elements
// violates Go string immutability and can cause data races or SIGSEGV on literals.
func Byte(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}
