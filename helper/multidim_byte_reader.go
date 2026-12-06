package helper

import (
	"errors"
	"io"
)

var errNilWriter = errors.New("helper: writer cannot be nil")

// MultiDimByteReader implements io.Reader and io.WriterTo over a slice of byte
// slices without flattening them into a contiguous buffer. It aliases the
// caller's outer slice; callers must not mutate it without calling Reset.
type MultiDimByteReader struct {
	s                          [][]byte // slices
	currentSliceIndex          int      // index of current slice
	currentIndexInCurrentSlice int      // index of current byte in current slice
	currentSliceLen            int      // length of current slice
	totalLen                   int      // total length of all slices
}

func (r *MultiDimByteReader) advanceEmptySlices() {
	for r.currentSliceIndex < r.totalLen && r.currentIndexInCurrentSlice >= r.currentSliceLen {
		r.currentSliceIndex++
		r.currentIndexInCurrentSlice = 0
		r.currentSliceLen = getLen(r.s, r.currentSliceIndex)
	}
}

func (r *MultiDimByteReader) Read(b []byte) (n int, err error) {
	if r == nil {
		return 0, io.EOF
	}
	r.advanceEmptySlices()
	if r.currentSliceIndex >= r.totalLen {
		return 0, io.EOF
	}
	if len(b) == 0 {
		return 0, nil
	}

	n = copy(b, r.s[r.currentSliceIndex][r.currentIndexInCurrentSlice:])

	if r.currentIndexInCurrentSlice+n >= r.currentSliceLen {
		r.currentSliceIndex++
		r.currentIndexInCurrentSlice = 0
		r.currentSliceLen = getLen(r.s, r.currentSliceIndex)
	} else {
		r.currentIndexInCurrentSlice += n
	}

	return n, nil
}

// Len returns the total unread byte count across all remaining slices.
func (r *MultiDimByteReader) Len() int {
	if r == nil || r.currentSliceIndex >= r.totalLen {
		return 0
	}
	total := max(r.currentSliceLen-r.currentIndexInCurrentSlice, 0)
	for i := r.currentSliceIndex + 1; i < r.totalLen; i++ {
		total += len(r.s[i])
	}
	return total
}

// WriteTo writes all remaining slices directly to w without per-slice Read overhead.
func (r *MultiDimByteReader) WriteTo(w io.Writer) (int64, error) {
	if r == nil {
		return 0, nil
	}
	if w == nil {
		return 0, errNilWriter
	}
	var written int64
	for r.currentSliceIndex < r.totalLen {
		chunk := r.s[r.currentSliceIndex][r.currentIndexInCurrentSlice:]
		if len(chunk) > 0 {
			n, err := w.Write(chunk)
			if n < 0 {
				n = 0
			}
			if n > len(chunk) {
				n = len(chunk)
			}
			written += int64(n)
			r.currentIndexInCurrentSlice += n
			if r.currentIndexInCurrentSlice >= r.currentSliceLen {
				r.currentSliceIndex++
				r.currentIndexInCurrentSlice = 0
				r.currentSliceLen = getLen(r.s, r.currentSliceIndex)
			}
			if err != nil {
				return written, err
			}
			if n != len(chunk) {
				return written, io.ErrShortWrite
			}
			continue
		}
		r.currentSliceIndex++
		r.currentIndexInCurrentSlice = 0
		r.currentSliceLen = getLen(r.s, r.currentSliceIndex)
	}
	return written, nil
}

func getLen(b [][]byte, index int) int {
	if index >= len(b) {
		return 0
	}

	return len(b[index])
}

func (r *MultiDimByteReader) Reset(b [][]byte) {
	if r == nil {
		return
	}
	*r = MultiDimByteReader{b, 0, 0, getLen(b, 0), len(b)}
}

func (r *MultiDimByteReader) ResetPositions() {
	if r == nil {
		return
	}
	r.currentSliceLen = getLen(r.s, 0)
	r.currentSliceIndex = 0
	r.currentIndexInCurrentSlice = 0
}

func NewMultiDimByteReader(b [][]byte) *MultiDimByteReader {
	return &MultiDimByteReader{b, 0, 0, getLen(b, 0), len(b)}
}
