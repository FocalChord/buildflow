package recorder

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ErrSchema is returned when a file's schema version is not readable by this
// build. Only the major version matters: buildflow.flight/v1 readers accept
// any v1 file.
var ErrSchema = errors.New("recorder: unsupported schema version")

// Reader streams records back from a flight-recorder file; it is the replay
// head of the Wind Tunnel (feature 13) and the audit tool's input.
type Reader struct {
	sc   *bufio.Scanner
	line int
}

// NewReader wraps r for record-at-a-time reading.
func NewReader(r io.Reader) *Reader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &Reader{sc: sc}
}

// Next returns the next record, or io.EOF at end of stream.
func (r *Reader) Next() (Record, error) {
	for r.sc.Scan() {
		r.line++
		raw := strings.TrimSpace(r.sc.Text())
		if raw == "" {
			continue
		}
		var rec Record
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			return Record{}, fmt.Errorf("recorder: line %d: %w", r.line, err)
		}
		if !strings.HasPrefix(rec.V, "buildflow.flight/v1") {
			return Record{}, fmt.Errorf("%w: %q at line %d", ErrSchema, rec.V, r.line)
		}
		return rec, nil
	}
	if err := r.sc.Err(); err != nil {
		return Record{}, fmt.Errorf("recorder: scan: %w", err)
	}
	return Record{}, io.EOF
}

// All reads the remaining records into memory; convenient for audits and tests.
func (r *Reader) All() ([]Record, error) {
	var out []Record
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
}
