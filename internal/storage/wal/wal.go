// Package wal is the on-disk Storage: a write-ahead log of CRC-32C framed
// records plus an atomically replaced snapshot file.
//
// File layout in the directory:
//
//	wal        sequence of records  [len u32 LE][crc32c u32 LE][type u8][payload]
//	           crc covers type||payload, len is len(payload)
//	snapshot   [crc32c u32][index u64][term u64][data...]   (crc over the rest)
//
// Record types: HARDSTATE{term, vote}, ENTRIES{prev, entries...} (truncate
// after prev, then append), SNAPMETA{index, term, keep}.
//
// Recovery replays records until the first short read or bad CRC (a torn tail
// from a crash in the middle of a write) and cuts the file there, so a
// recovered log is always a prefix of what was written.
//
// A snapshot changes the log layout, so Sync handles it by writing the
// snapshot file (tmp, fsync, rename, fsync dir) and then rewriting the whole
// WAL from the in-memory image (wal.new, fsync, rename, fsync dir). A crash
// between the two renames leaves a new snapshot next to an old WAL; Open
// repairs that (see reconcile).
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
)

const (
	recHardState byte = 1
	recEntries   byte = 2
	recSnapMeta  byte = 3

	maxRecord = 1 << 30 // a "length" above this is garbage, not a record
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Hooks lets tests stop the sequence of a snapshot write at a given step to
// prove that every intermediate directory state is recoverable. Step names:
// "snapshot-written", "snapshot-renamed", "wal-new-written", "wal-renamed".
// Returning an error aborts Sync at that point.
type Hooks struct {
	AfterStep func(step string) error
}

type Options struct {
	// NoFsync skips every fsync (benchmarks only, labelled unsafe: a power
	// loss can lose acknowledged data). Data is still written to the OS.
	NoFsync bool
	Hooks   Hooks
}

type WAL struct {
	dir  string
	opts Options
	f    *os.File
	w    *bufio.Writer
	m    *storage.Model

	// snapPending is set by SaveSnapshot until the next Sync.
	snapPending bool
	dirty       bool

	// Syncs counts fsync batches (tests and stats).
	Syncs int
}

// Open creates dir if needed and recovers the state stored in it.
func Open(dir string, opts Options) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// A leftover tmp file is a half-written replacement; the old file is intact.
	_ = os.Remove(filepath.Join(dir, "snapshot.tmp"))
	_ = os.Remove(filepath.Join(dir, "wal.new"))

	m := &storage.Model{}
	good, err := replay(filepath.Join(dir, "wal"), m)
	if err != nil {
		return nil, err
	}
	if err := reconcile(dir, m); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "wal"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	// Cut the torn tail so new records are appended after the last good one.
	if err := f.Truncate(good); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return &WAL{dir: dir, opts: opts, f: f, w: bufio.NewWriterSize(f, 1<<16), m: m}, nil
}

// replay reads the WAL into m and returns the offset after the last good record.
func replay(path string, m *storage.Model) (int64, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<16)
	var good int64
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return good, nil // EOF or short header: torn tail
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n > maxRecord {
			return good, nil
		}
		body := make([]byte, 1+int(n))
		if _, err := io.ReadFull(r, body); err != nil {
			return good, nil
		}
		if crc32.Checksum(body, castagnoli) != sum {
			return good, nil
		}
		if !applyRecord(m, body[0], body[1:]) {
			return good, nil // CRC was fine but the payload is not ours: treat as torn
		}
		good += int64(8 + len(body))
	}
}

func applyRecord(m *storage.Model, typ byte, p []byte) (ok bool) {
	defer func() {
		// A well-formed CRC over nonsense (only possible with a fuzzer) must
		// not panic recovery; it ends the replay like any other bad record.
		if recover() != nil {
			ok = false
		}
	}()
	switch typ {
	case recHardState:
		if len(p) != 16 {
			return false
		}
		m.SetHardState(binary.LittleEndian.Uint64(p[0:8]), binary.LittleEndian.Uint64(p[8:16]))
	case recEntries:
		if len(p) < 8 {
			return false
		}
		prev := binary.LittleEndian.Uint64(p[0:8])
		p = p[8:]
		var ents []*pb.Entry
		for len(p) > 0 {
			l, k := binary.Uvarint(p)
			if k <= 0 || uint64(len(p)-k) < l {
				return false
			}
			e := &pb.Entry{}
			if proto.Unmarshal(p[k:k+int(l)], e) != nil {
				return false
			}
			ents = append(ents, e)
			p = p[k+int(l):]
		}
		if prev < m.Snap.Index || prev > m.LastIndex() {
			return false
		}
		for i, e := range ents {
			if e.Index != prev+1+uint64(i) {
				return false
			}
		}
		m.Append(prev, ents)
	case recSnapMeta:
		if len(p) != 17 {
			return false
		}
		m.SaveSnapshot(storage.SnapMeta{
			Index: binary.LittleEndian.Uint64(p[0:8]),
			Term:  binary.LittleEndian.Uint64(p[8:16]),
		}, nil, p[16] == 1)
	default:
		return false
	}
	return true
}

// reconcile combines the replayed WAL with the snapshot file.
func reconcile(dir string, m *storage.Model) error {
	meta, data, err := readSnapshot(dir)
	if err != nil {
		return err
	}
	switch {
	case meta.Index == 0 && m.Snap.Index == 0:
		return nil
	case meta.Index == m.Snap.Index && meta.Term == m.Snap.Term:
		m.SnapData = data
	case meta.Index > m.Snap.Index:
		// The snapshot was renamed into place but the WAL still describes the
		// older layout (crash between the two renames of Sync). Keep the log
		// suffix only if the WAL has the snapshot's last entry with the same
		// term (Figure 13 rules 6-7); otherwise the old entries may belong to
		// a different history and must be dropped.
		t, ok := m.TermAt(meta.Index)
		m.SaveSnapshot(meta, data, ok && t == meta.Term)
	default:
		return fmt.Errorf("wal: snapshot file (index %d) is older than the log's snapshot marker (index %d)", meta.Index, m.Snap.Index)
	}
	return nil
}

func readSnapshot(dir string) (storage.SnapMeta, []byte, error) {
	b, err := os.ReadFile(filepath.Join(dir, "snapshot"))
	if errors.Is(err, os.ErrNotExist) {
		return storage.SnapMeta{}, nil, nil
	}
	if err != nil {
		return storage.SnapMeta{}, nil, err
	}
	// The file is replaced atomically, so a bad CRC is corruption, not a torn
	// write: refuse to start rather than silently forget committed state.
	if len(b) < 20 || crc32.Checksum(b[4:], castagnoli) != binary.LittleEndian.Uint32(b[0:4]) {
		return storage.SnapMeta{}, nil, errors.New("wal: snapshot file is corrupt")
	}
	return storage.SnapMeta{
		Index: binary.LittleEndian.Uint64(b[4:12]),
		Term:  binary.LittleEndian.Uint64(b[12:20]),
	}, b[20:], nil
}

func (w *WAL) Load() (storage.State, error) { return w.m.State(), nil }

func (w *WAL) LogBytes() int { return w.m.LogBytes() }

func frame(typ byte, payload []byte) []byte {
	body := make([]byte, 1+len(payload))
	body[0] = typ
	copy(body[1:], payload)
	out := make([]byte, 8, 8+len(body))
	binary.LittleEndian.PutUint32(out[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(out[4:8], crc32.Checksum(body, castagnoli))
	return append(out, body...)
}

func (w *WAL) writeRecord(typ byte, payload []byte) {
	w.w.Write(frame(typ, payload)) // bufio errors are sticky and surface in Flush at Sync
}

func hardPayload(term, vote uint64) []byte {
	p := binary.LittleEndian.AppendUint64(nil, term)
	return binary.LittleEndian.AppendUint64(p, vote)
}

func (w *WAL) SetHardState(term, vote uint64) {
	w.m.SetHardState(term, vote)
	w.writeRecord(recHardState, hardPayload(term, vote))
	w.dirty = true
}

func (w *WAL) Append(prev uint64, ents []*pb.Entry) {
	w.m.Append(prev, ents)
	w.writeRecord(recEntries, encodeEntries(prev, ents))
	w.dirty = true
}

func encodeEntries(prev uint64, ents []*pb.Entry) []byte {
	p := binary.LittleEndian.AppendUint64(nil, prev)
	for _, e := range ents {
		b, err := proto.Marshal(e)
		if err != nil {
			panic(err) // cannot happen for a well-formed Entry
		}
		p = binary.AppendUvarint(p, uint64(len(b)))
		p = append(p, b...)
	}
	return p
}

func (w *WAL) SaveSnapshot(meta storage.SnapMeta, data []byte, keepSuffix bool) {
	w.m.SaveSnapshot(meta, data, keepSuffix)
	w.snapPending = true
	w.dirty = true
}

func (w *WAL) step(name string) error {
	if w.opts.Hooks.AfterStep != nil {
		return w.opts.Hooks.AfterStep(name)
	}
	return nil
}

func (w *WAL) syncDir() error {
	if w.opts.NoFsync {
		return nil
	}
	d, err := os.Open(w.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Sync makes everything buffered durable: one fsync for the whole batch.
func (w *WAL) Sync() error {
	if !w.dirty {
		return nil
	}
	w.Syncs++
	if w.snapPending {
		if err := w.persistSnapshotAndRewrite(); err != nil {
			return err
		}
		w.snapPending, w.dirty = false, false
		return nil
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	if !w.opts.NoFsync {
		if err := w.f.Sync(); err != nil {
			return err
		}
	}
	w.dirty = false
	return nil
}

func (w *WAL) persistSnapshotAndRewrite() error {
	// 1. snapshot file
	tmp := filepath.Join(w.dir, "snapshot.tmp")
	body := make([]byte, 16, 16+len(w.m.SnapData))
	binary.LittleEndian.PutUint64(body[0:8], w.m.Snap.Index)
	binary.LittleEndian.PutUint64(body[8:16], w.m.Snap.Term)
	body = append(body, w.m.SnapData...)
	buf := binary.LittleEndian.AppendUint32(nil, crc32.Checksum(body, castagnoli))
	buf = append(buf, body...)
	if err := writeFile(tmp, buf, !w.opts.NoFsync); err != nil {
		return err
	}
	if err := w.step("snapshot-written"); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, "snapshot")); err != nil {
		return err
	}
	if err := w.syncDir(); err != nil {
		return err
	}
	if err := w.step("snapshot-renamed"); err != nil {
		return err
	}
	// 2. rewrite the WAL from the in-memory image (hard state, snapshot
	// marker, retained entries). Buffered records of this batch are covered
	// because the image already includes them.
	rec := frame(recHardState, hardPayload(w.m.Term, w.m.Vote))
	meta := binary.LittleEndian.AppendUint64(nil, w.m.Snap.Index)
	meta = binary.LittleEndian.AppendUint64(meta, w.m.Snap.Term)
	rec = append(rec, frame(recSnapMeta, append(meta, 1))...)
	if len(w.m.Entries) > 0 {
		rec = append(rec, frame(recEntries, encodeEntries(w.m.Snap.Index, w.m.Entries))...)
	}
	newPath := filepath.Join(w.dir, "wal.new")
	if err := writeFile(newPath, rec, !w.opts.NoFsync); err != nil {
		return err
	}
	if err := w.step("wal-new-written"); err != nil {
		return err
	}
	if err := os.Rename(newPath, filepath.Join(w.dir, "wal")); err != nil {
		return err
	}
	if err := w.syncDir(); err != nil {
		return err
	}
	// switch to appending to the new file
	w.f.Close()
	f, err := os.OpenFile(filepath.Join(w.dir, "wal"), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	w.f = f
	w.w = bufio.NewWriterSize(f, 1<<16)
	return w.step("wal-renamed")
}

func writeFile(path string, data []byte, doSync bool) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if doSync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

// Close flushes buffered records to the OS (not an fsync) and closes the file.
func (w *WAL) Close() error {
	if err := w.w.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}
