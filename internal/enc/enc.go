// Package enc has the few helpers the state machines use to write snapshots:
// uvarints and length-prefixed byte strings. A snapshot must be a pure function
// of the state (sorted keys, no map order), so every state machine builds it
// with these and nothing else.
package enc

import (
	"encoding/binary"
	"errors"
)

var ErrCorrupt = errors.New("enc: corrupt snapshot")

func AppendUvarint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }

// AppendBytes appends a uvarint length and the bytes.
func AppendBytes(b []byte, s []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func AppendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// Reader reads what the Append functions wrote. The first error sticks; check
// Err (and Rest) once at the end.
type Reader struct {
	b   []byte
	Err error
}

func NewReader(b []byte) *Reader { return &Reader{b: b} }

func (r *Reader) Uvarint() uint64 {
	if r.Err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.Err = ErrCorrupt
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *Reader) Bytes() []byte {
	n := r.Uvarint()
	if r.Err != nil || n > uint64(len(r.b)) {
		r.Err = ErrCorrupt
		return nil
	}
	s := r.b[:n:n]
	r.b = r.b[n:]
	return s
}

func (r *Reader) Str() string { return string(r.Bytes()) }

// Done reports corruption if bytes are left over.
func (r *Reader) Done() error {
	if r.Err == nil && len(r.b) != 0 {
		r.Err = ErrCorrupt
	}
	return r.Err
}
