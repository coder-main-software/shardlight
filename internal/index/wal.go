package index

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// wal records writes not yet committed to a segment. Record: len(u32) crc(u32) JSON.
type wal struct {
	f    *os.File
	size int64
}

type walRecord struct {
	Op  string    `json:"op"` // "add" | "del"
	ID  string    `json:"id,omitempty"`
	Doc *Document `json:"doc,omitempty"`
}

const maxRecord = 64 << 20

// openWAL replays the log and truncates a torn tail left by a crash.
func openWAL(path string, apply func(walRecord) error) (*wal, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	r := bufio.NewReader(f)
	var good int64
	for {
		var h [8]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			f.Close()
			return nil, err
		}
		n := binary.LittleEndian.Uint32(h[:4])
		if n > maxRecord {
			break
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			break
		}
		var rec walRecord
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(h[4:]) || json.Unmarshal(payload, &rec) != nil {
			break
		}
		if err := apply(rec); err != nil {
			f.Close()
			return nil, err
		}
		good += int64(8 + n)
	}
	w := &wal{f: f, size: good}
	if err := w.truncate(good); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

// append writes a batch; on failure it rolls back so no bad record remains in the middle.
func (w *wal) append(recs []walRecord, sync bool) error {
	var buf []byte
	for _, rec := range recs {
		p, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		if len(p) > maxRecord {
			return errors.New("document exceeds 64MB")
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(p)))
		buf = binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(p))
		buf = append(buf, p...)
	}
	_, err := w.f.Write(buf)
	if err == nil && sync {
		err = w.f.Sync()
	}
	if err != nil {
		return errors.Join(err, w.truncate(w.size))
	}
	w.size += int64(len(buf))
	return nil
}

func (w *wal) truncate(n int64) error {
	if err := w.f.Truncate(n); err != nil {
		return err
	}
	if _, err := w.f.Seek(n, io.SeekStart); err != nil {
		return err
	}
	w.size = n
	return nil
}
