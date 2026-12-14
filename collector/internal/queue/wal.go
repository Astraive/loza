package queue

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	walRecordEnqueue  byte = 1
	walRecordComplete byte = 2

	// walHeaderSize is 4 bytes CRC32 + 1 byte record type + 4 bytes payload length.
	walHeaderSize = 4 + 1 + 4

	defaultWALSegmentMaxBytes int64 = 4 * 1024 * 1024 // 4 MiB

	walFilePrefix = "wal-"
	walFileSuffix = ".log"
)

type wal struct {
	mu              sync.Mutex
	dir             string
	maxSegmentBytes int64

	activeSeq  uint64
	activeFile *os.File
	activeSize int64
	closed     bool

	// segments lists all existing segment sequence numbers in ascending order.
	segments []uint64
	// eventSegment maps each live (unacknowledged) event ID to the segment
	// sequence number where its enqueue record resides.
	eventSegment map[string]uint64
	// segmentLive counts live (unacknowledged) events per segment.
	segmentLive map[uint64]int

	// Unexported test hooks; default to standard os.File / os operations when nil.
	syncFileFn     func(*os.File) error
	truncateFileFn func(*os.File, int64) error
	openSegmentFn  func(string, int, os.FileMode) (*os.File, error)
	syncDirFn      func(string) error
}

func (w *wal) syncFile(f *os.File) error {
	if w.syncFileFn != nil {
		return w.syncFileFn(f)
	}
	return f.Sync()
}

func (w *wal) truncateFile(f *os.File, size int64) error {
	if w.truncateFileFn != nil {
		return w.truncateFileFn(f, size)
	}
	return f.Truncate(size)
}

func (w *wal) openSegment(name string, flag int, perm os.FileMode) (*os.File, error) {
	if w.openSegmentFn != nil {
		return w.openSegmentFn(name, flag, perm)
	}
	return os.OpenFile(name, flag, perm)
}

func (w *wal) syncWALDir(dir string) error {
	if w.syncDirFn != nil {
		return w.syncDirFn(dir)
	}
	return syncDir(dir)
}

func openWAL(dir string) (*wal, []Event, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("mkdir wal dir: %w", err)
	}

	seqs, err := listWALSegments(dir)
	if err != nil {
		return nil, nil, err
	}

	w := &wal{
		dir:             dir,
		maxSegmentBytes: defaultWALSegmentMaxBytes,
		eventSegment:    make(map[string]uint64),
		segmentLive:     make(map[uint64]int),
	}

	pending := make(map[string]Event)
	order := make([]string, 0)

	for _, seq := range seqs {
		segPath := w.segmentPath(seq)
		if err := w.replaySegment(seq, segPath, pending, &order); err != nil {
			return nil, nil, err
		}
		w.segments = append(w.segments, seq)
	}

	if len(w.segments) == 0 {
		if err := w.openNewSegmentLocked(1); err != nil {
			return nil, nil, err
		}
	} else {
		lastSeq := w.segments[len(w.segments)-1]
		f, err := os.OpenFile(w.segmentPath(lastSeq), os.O_APPEND|os.O_RDWR, 0o600)
		if err != nil {
			return nil, nil, fmt.Errorf("open active wal segment: %w", err)
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("stat active wal segment: %w", err)
		}
		w.activeSeq = lastSeq
		w.activeFile = f
		w.activeSize = st.Size()
	}

	if err := w.compactLocked(); err != nil {
		_ = w.activeFile.Close()
		w.activeFile = nil
		w.closed = true
		return nil, nil, err
	}

	replayed := make([]Event, 0, len(pending))
	for _, id := range order {
		if evt, ok := pending[id]; ok {
			replayed = append(replayed, evt)
			delete(pending, id)
		}
	}

	return w, replayed, nil
}

func (w *wal) segmentPath(seq uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf("%s%08d%s", walFilePrefix, seq, walFileSuffix))
}

func listWALSegments(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read wal dir: %w", err)
	}
	var seqs []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, walFilePrefix) || !strings.HasSuffix(name, walFileSuffix) {
			continue
		}
		rawSeq := strings.TrimSuffix(strings.TrimPrefix(name, walFilePrefix), walFileSuffix)
		seq, err := strconv.ParseUint(rawSeq, 10, 64)
		if err != nil || seq == 0 {
			continue
		}
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs, nil
}

func (w *wal) replaySegment(seq uint64, path string, pending map[string]Event, order *[]string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open wal segment %s: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat wal segment %s: %w", path, err)
	}
	fileSize := st.Size()

	var offset int64
	var header [walHeaderSize]byte
	truncated := false

	for offset < fileSize {
		n, err := io.ReadFull(f, header[:])
		if err == io.EOF && n == 0 {
			break
		}
		if err != nil {
			truncated = true
			break
		}

		wantCRC := binary.BigEndian.Uint32(header[0:4])
		recType := header[4]
		payloadLen := binary.BigEndian.Uint32(header[5:9])

		if recType != walRecordEnqueue && recType != walRecordComplete {
			truncated = true
			break
		}
		remaining := fileSize - (offset + walHeaderSize)
		if int64(payloadLen) > remaining {
			truncated = true
			break
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			truncated = true
			break
		}

		if walRecordCRC(recType, payloadLen, payload) != wantCRC {
			truncated = true
			break
		}

		switch recType {
		case walRecordEnqueue:
			var evt Event
			if err := json.Unmarshal(payload, &evt); err != nil || evt.ID == "" {
				truncated = true
				break
			}
			if prevSeq, exists := w.eventSegment[evt.ID]; exists {
				w.segmentLive[prevSeq]--
			} else {
				*order = append(*order, evt.ID)
			}
			pending[evt.ID] = evt
			w.eventSegment[evt.ID] = seq
			w.segmentLive[seq]++
		case walRecordComplete:
			id := string(payload)
			if prevSeq, exists := w.eventSegment[id]; exists {
				delete(w.eventSegment, id)
				w.segmentLive[prevSeq]--
			}
			delete(pending, id)
		}

		if truncated {
			break
		}
		offset += walHeaderSize + int64(payloadLen)
	}

	if truncated {
		if err := f.Truncate(offset); err != nil {
			return fmt.Errorf("truncate torn wal segment %s: %w", path, err)
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("sync truncated wal segment %s: %w", path, err)
		}
	}

	return nil
}

func walRecordCRC(recType byte, payloadLen uint32, payload []byte) uint32 {
	var meta [5]byte
	meta[0] = recType
	binary.BigEndian.PutUint32(meta[1:5], payloadLen)
	crc := crc32.ChecksumIEEE(meta[:])
	return crc32.Update(crc, crc32.IEEETable, payload)
}

func encodeWALRecord(recType byte, payload []byte) []byte {
	payloadLen := uint32(len(payload))
	buf := make([]byte, walHeaderSize+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], walRecordCRC(recType, payloadLen, payload))
	buf[4] = recType
	binary.BigEndian.PutUint32(buf[5:9], payloadLen)
	copy(buf[walHeaderSize:], payload)
	return buf
}

func (w *wal) AppendEnqueue(event Event) error {
	return w.AppendEnqueueBatch([]Event{event})
}

func (w *wal) AppendEnqueueBatch(events []Event) error {
	if len(events) == 0 {
		return nil
	}
	var buf []byte
	for _, event := range events {
		encoded, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("marshal wal event %s: %w", event.ID, err)
		}
		buf = append(buf, encodeWALRecord(walRecordEnqueue, encoded)...)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal is closed")
	}
	if w.activeFile == nil {
		return errors.New("wal active segment unavailable")
	}
	if err := w.maybeRotateLocked(int64(len(buf))); err != nil {
		return err
	}
	if err := w.writeAndSyncLocked(buf); err != nil {
		return err
	}

	for _, event := range events {
		if prevSeq, exists := w.eventSegment[event.ID]; exists {
			w.segmentLive[prevSeq]--
		}
		w.eventSegment[event.ID] = w.activeSeq
		w.segmentLive[w.activeSeq]++
	}
	return nil
}

func (w *wal) AppendComplete(eventIDs []string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	var buf []byte
	for _, id := range eventIDs {
		buf = append(buf, encodeWALRecord(walRecordComplete, []byte(id))...)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal is closed")
	}
	if w.activeFile == nil {
		return errors.New("wal active segment unavailable")
	}
	if err := w.maybeRotateLocked(int64(len(buf))); err != nil {
		return err
	}
	if err := w.writeAndSyncLocked(buf); err != nil {
		return err
	}

	for _, id := range eventIDs {
		if segSeq, exists := w.eventSegment[id]; exists {
			delete(w.eventSegment, id)
			w.segmentLive[segSeq]--
		}
	}

	return w.compactLocked()
}

func (w *wal) rollbackUncommittedLocked(startPos int64, written int, cause error) error {
	truncErr := w.truncateFile(w.activeFile, startPos)
	if truncErr != nil {
		if st, statErr := w.activeFile.Stat(); statErr == nil {
			w.activeSize = st.Size()
		} else {
			w.activeSize = startPos + int64(written)
		}
	}
	return errors.Join(cause, truncErr)
}

func (w *wal) writeAndSyncLocked(buf []byte) error {
	startPos := w.activeSize
	n, err := w.activeFile.Write(buf)
	if err != nil || n != len(buf) {
		if err == nil {
			err = io.ErrShortWrite
		}
		return w.rollbackUncommittedLocked(startPos, n, err)
	}
	if err := w.syncFile(w.activeFile); err != nil {
		return w.rollbackUncommittedLocked(startPos, n, err)
	}
	w.activeSize = startPos + int64(n)
	return nil
}

func (w *wal) maybeRotateLocked(incomingBytes int64) error {
	if w.maxSegmentBytes <= 0 || w.activeSize == 0 || w.activeSize+incomingBytes <= w.maxSegmentBytes {
		return nil
	}
	if err := w.syncFile(w.activeFile); err != nil {
		return err
	}
	oldFile := w.activeFile
	if err := w.openNewSegmentLocked(w.activeSeq + 1); err != nil {
		return err
	}
	if err := oldFile.Close(); err != nil {
		return fmt.Errorf("close rotated wal segment: %w", err)
	}
	return nil
}

func (w *wal) openNewSegmentLocked(seq uint64) error {
	path := w.segmentPath(seq)
	f, err := w.openSegment(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("create wal segment %s: %w", path, err)
	}
	if err := w.syncWALDir(w.dir); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync wal dir: %w", err)
	}
	w.activeSeq = seq
	w.activeFile = f
	w.activeSize = 0
	w.segments = append(w.segments, seq)
	return nil
}

// compactLocked deletes fully acknowledged sealed segments strictly as a prefix
// from the oldest segment forward. Removing only oldest segments guarantees
// that a completion record in a newer segment is never deleted while an older
// segment still contains a live enqueue record that could be resurrected.
func (w *wal) compactLocked() error {
	removed := false
	for len(w.segments) > 1 {
		oldest := w.segments[0]
		if oldest == w.activeSeq || w.segmentLive[oldest] > 0 {
			break
		}
		if err := os.Remove(w.segmentPath(oldest)); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove wal segment %d: %w", oldest, err)
		}
		delete(w.segmentLive, oldest)
		w.segments = w.segments[1:]
		removed = true
	}
	if removed {
		if err := w.syncWALDir(w.dir); err != nil {
			return fmt.Errorf("sync wal dir after compaction: %w", err)
		}
	}

	// If no live events remain anywhere and only the active segment exists,
	// truncate it when it has accumulated data so disk usage stays bounded.
	if len(w.segments) == 1 && len(w.eventSegment) == 0 && w.activeFile != nil && w.activeSize > 0 {
		if err := w.activeFile.Truncate(0); err != nil {
			return fmt.Errorf("truncate empty active wal segment: %w", err)
		}
		if _, err := w.activeFile.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("seek truncated active wal segment: %w", err)
		}
		if err := w.activeFile.Sync(); err != nil {
			return fmt.Errorf("sync truncated active wal segment: %w", err)
		}
		w.activeSize = 0
	}

	return nil
}

func (w *wal) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.activeFile == nil {
		return nil
	}
	compactErr := w.compactLocked()
	syncErr := w.syncFile(w.activeFile)
	closeErr := w.activeFile.Close()
	w.activeFile = nil
	return errors.Join(compactErr, syncErr, closeErr)
}

// syncDir fsyncs a directory so newly created, renamed, or unlinked entries
// are durable across power loss or OS crashes.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
