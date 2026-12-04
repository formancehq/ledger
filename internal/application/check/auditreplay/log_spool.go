package auditreplay

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

const logSpoolBufferBytes = 64 << 10

// logSpool uses one sequential file for the expected logs. It stores a
// big-endian uint32 length before each protobuf. The reader needs no on-disk
// index or per-record metadata in memory.
type logSpool struct {
	file     *os.File
	writer   *bufio.Writer
	reader   *bufio.Reader
	ctx      context.Context
	frame    []byte
	maxFrame uint32
	last     uint64
	pending  uint64
	ended    bool
}

func openLogSpool(dir string) (*logSpool, error) {
	file, err := os.CreateTemp(dir, "expected-logs-*")
	if err != nil {
		return nil, fmt.Errorf("creating expected log stream: %w", err)
	}

	return &logSpool{file: file, writer: bufio.NewWriterSize(file, logSpoolBufferBytes)}, nil
}

func (s *logSpool) Append(logs []*commonpb.Log) error {
	if s.writer == nil {
		return errors.New("expected log stream is not writable")
	}
	for _, log := range logs {
		seq := log.GetSequence()
		if seq <= s.last {
			return fmt.Errorf("expected log sequence %d follows %d", seq, s.last)
		}
		size := log.SizeVT()
		if size <= 0 || uint64(size) > math.MaxUint32 {
			return fmt.Errorf("invalid expected log frame size %d", size)
		}
		s.frame = slices.Grow(s.frame[:0], size)[:size]
		if _, err := log.MarshalToSizedBufferVT(s.frame); err != nil {
			return fmt.Errorf("encoding expected log %d: %w", seq, err)
		}
		var header [4]byte
		frameSize := uint32(size) // #nosec G115 -- The frame length was checked above.
		binary.BigEndian.PutUint32(header[:], frameSize)
		if _, err := s.writer.Write(header[:]); err != nil {
			return err
		}
		if _, err := s.writer.Write(s.frame); err != nil {
			return err
		}
		s.last, s.pending = seq, s.pending+1
		s.maxFrame = max(s.maxFrame, frameSize)
	}

	return nil
}

func (s *logSpool) Finish(ctx context.Context) (cursor.Cursor[*commonpb.Log], error) {
	if s.writer == nil {
		return nil, errors.New("expected log stream is not writable")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.writer.Flush(); err != nil {
		return nil, fmt.Errorf("flushing expected log stream: %w", err)
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewinding expected log stream: %w", err)
	}
	s.reader = bufio.NewReaderSize(s.file, logSpoolBufferBytes)
	s.ctx, s.writer, s.last = ctx, nil, 0

	return s, nil
}

func (s *logSpool) Next() (*commonpb.Log, error) {
	if s.reader == nil {
		return nil, errors.New("expected log stream is not readable")
	}
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if s.pending == 0 {
		if !s.ended {
			if _, err := s.reader.ReadByte(); !errors.Is(err, io.EOF) {
				if err != nil {
					return nil, fmt.Errorf("checking expected log stream end: %w", err)
				}

				return nil, errors.New("unexpected trailing data in expected log stream")
			}
			s.ended = true
		}

		return nil, io.EOF
	}
	var header [4]byte
	if _, err := io.ReadFull(s.reader, header[:]); err != nil {
		return nil, fmt.Errorf("reading expected log frame header: %w", unexpectedLogEOF(err))
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > s.maxFrame {
		return nil, fmt.Errorf("invalid expected log frame size %d (maximum %d)", size, s.maxFrame)
	}
	s.frame = s.frame[:int(size)] // #nosec G115 -- maxFrame bounds the conversion and the retained buffer.
	if _, err := io.ReadFull(s.reader, s.frame); err != nil {
		return nil, fmt.Errorf("reading expected log frame body: %w", unexpectedLogEOF(err))
	}
	log := new(commonpb.Log)
	if err := log.UnmarshalVT(s.frame); err != nil {
		return nil, fmt.Errorf("decoding expected log frame: %w", err)
	}
	seq := log.GetSequence()
	if seq <= s.last {
		return nil, fmt.Errorf("expected log sequence %d follows %d", seq, s.last)
	}
	s.last, s.pending = seq, s.pending-1

	return log, nil
}

func unexpectedLogEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}

	return err
}

func (s *logSpool) Close() error {
	if s.file == nil {
		return nil
	}
	file := s.file
	s.file, s.writer, s.reader, s.ctx, s.frame = nil, nil, nil, nil, nil

	return errors.Join(file.Close(), os.Remove(file.Name()))
}
