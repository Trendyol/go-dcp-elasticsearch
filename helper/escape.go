package helper

import (
	"bytes"
	"unicode/utf8"
)

const hexDigits = "0123456789abcdef"

var (
	EscapeBytes = []byte{
		34, // quote
	}
	BackSlash byte = 92
)

func needsEscapeWith(docID, escapeBytes []byte) bool {
	if len(escapeBytes) == 0 {
		return false
	}
	if len(escapeBytes) == 1 {
		return bytes.IndexByte(docID, escapeBytes[0]) >= 0
	}
	for _, byt := range docID {
		if bytes.IndexByte(escapeBytes, byt) >= 0 {
			return true
		}
	}
	return false
}

// EscapePredefinedBytes escapes any byte listed in EscapeBytes by prefixing BackSlash.
// Returns docID directly without allocating when no escaping is needed; callers
// must treat the returned slice as read-only to avoid mutating docID in place.
func EscapePredefinedBytes(docID []byte) []byte {
	escapeBytes := EscapeBytes
	if !needsEscapeWith(docID, escapeBytes) {
		return docID
	}
	return appendEscapedWith(make([]byte, 0, len(docID)+4), docID, escapeBytes, BackSlash)
}

// AppendEscapedPredefinedBytes appends docID to dst, prefixing any byte in EscapeBytes
// with BackSlash, avoiding intermediate slice allocations.
func AppendEscapedPredefinedBytes(dst, docID []byte) []byte {
	return appendEscapedWith(dst, docID, EscapeBytes, BackSlash)
}

func appendEscapedWith(dst, docID, escapeBytes []byte, backSlash byte) []byte {
	if len(escapeBytes) == 0 {
		return append(dst, docID...)
	}
	if len(escapeBytes) == 1 {
		target := escapeBytes[0]
		idx := bytes.IndexByte(docID, target)
		if idx < 0 {
			return append(dst, docID...)
		}
		for {
			dst = append(dst, docID[:idx]...)
			dst = append(dst, backSlash, target)
			docID = docID[idx+1:]
			idx = bytes.IndexByte(docID, target)
			if idx < 0 {
				return append(dst, docID...)
			}
		}
	}
	if !needsEscapeWith(docID, escapeBytes) {
		return append(dst, docID...)
	}
	for _, byt := range docID {
		if bytes.IndexByte(escapeBytes, byt) >= 0 {
			dst = append(dst, backSlash)
		}
		dst = append(dst, byt)
	}
	return dst
}

// AppendEscapedJSONString appends src to dst escaped as the interior of an RFC 8259
// JSON string literal (without surrounding quotes). It escapes '"', '\\', ASCII control
// bytes (0x00–0x1F), U+2028/U+2029 line separators, and replaces invalid UTF-8 bytes
// with \ufffd so values can never break JSON or NDJSON framing.
func AppendEscapedJSONString(dst, src []byte) []byte {
	start := 0
	for i := 0; i < len(src); {
		b := src[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, src[start:i]...)
			}
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRune(src[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, src[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i++
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				dst = append(dst, src[start:i]...)
			}
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(src) {
		dst = append(dst, src[start:]...)
	}
	return dst
}
