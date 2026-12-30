// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const dirPayloadSuffix = ".dat"

var (
	_ Sink = (*DiscardSink)(nil)
	_ Sink = (*DirSink)(nil)
)

// DiscardSink drains pushed payload streams to io.Discard and records atomic
// push statistics with zero disk I/O for long-running soak tests.
type DiscardSink struct {
	count            atomic.Int64
	totalBytes       atomic.Int64
	lastPushUnixNano atomic.Int64
}

// NewDiscardSink constructs a DiscardSink.
func NewDiscardSink() *DiscardSink {
	return &DiscardSink{}
}

// Name returns the sink identifier "discard".
func (s *DiscardSink) Name() string {
	return "discard"
}

// Push drains p.Body to io.Discard when non-nil and updates atomic push stats.
func (s *DiscardSink) Push(ctx context.Context, p Payload) error {
	if s == nil {
		return errors.New("sink discard: sink must not be nil")
	}
	if ctx == nil {
		return errors.New("sink discard: context must not be nil")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	n, err := drainToDiscard(p.Body)
	if err != nil {
		return fmt.Errorf("sink discard: drain body: %w", err)
	}

	s.count.Add(1)
	s.totalBytes.Add(n)
	s.lastPushUnixNano.Store(time.Now().UTC().UnixNano())
	return nil
}

// Count returns the total number of successful Push calls.
func (s *DiscardSink) Count() int64 {
	if s == nil {
		return 0
	}
	return s.count.Load()
}

// TotalBytes returns the total number of payload bytes drained.
func (s *DiscardSink) TotalBytes() int64 {
	if s == nil {
		return 0
	}
	return s.totalBytes.Load()
}

// LastPushAt returns the UTC timestamp of the most recent successful Push, or
// the zero time if no push has succeeded yet.
func (s *DiscardSink) LastPushAt() time.Time {
	if s == nil {
		return time.Time{}
	}
	ns := s.lastPushUnixNano.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

// DirSink writes each pushed payload atomically to a local directory and
// prunes older files per FeedType beyond maxFilesPerFeed.
type DirSink struct {
	dir             string
	maxFilesPerFeed int

	mu  sync.Mutex
	seq uint64
}

// NewDirSink validates directory configuration, creates dir if missing, and
// constructs a DirSink retaining up to maxFilesPerFeed files per feed type.
func NewDirSink(dir string, maxFilesPerFeed int) (*DirSink, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return nil, errors.New("sink: dir must not be empty")
	}
	if maxFilesPerFeed <= 0 {
		return nil, errors.New("sink: maxFilesPerFeed must be positive")
	}

	cleanDir := filepath.Clean(trimmed)
	if err := os.MkdirAll(cleanDir, 0o750); err != nil {
		return nil, fmt.Errorf("sink: create dir: %w", err)
	}

	return &DirSink{
		dir:             cleanDir,
		maxFilesPerFeed: maxFilesPerFeed,
	}, nil
}

// Name returns the sink identifier "dir".
func (s *DirSink) Name() string {
	return "dir"
}

// Push writes p atomically via a temporary file, fsync, and rename, then prunes
// oldest files for p.FeedType beyond maxFilesPerFeed. Payloads marked with
// X-Catcher-Not-Modified: true skip creating a file.
func (s *DirSink) Push(ctx context.Context, p Payload) error {
	if s == nil {
		return errors.New("sink dir: sink must not be nil")
	}
	if ctx == nil {
		return errors.New("sink dir: context must not be nil")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if !isValidFeedType(p.FeedType) {
		return fmt.Errorf("sink dir: unsupported feed type %q", p.FeedType)
	}

	if p.ExtraHeaders["X-Catcher-Not-Modified"] == "true" {
		if _, drainErr := drainToDiscard(p.Body); drainErr != nil {
			return fmt.Errorf("sink dir: drain not-modified body: %w", drainErr)
		}
		return nil
	}

	unixMs, seq := s.nextStamp()
	tmpPattern := fmt.Sprintf("%s_%013d_*.tmp", p.FeedType, unixMs)
	finalName := fmt.Sprintf("%s_%013d_%06d%s", p.FeedType, unixMs, seq, dirPayloadSuffix)
	finalPath := filepath.Join(s.dir, finalName)

	f, err := os.CreateTemp(s.dir, tmpPattern)
	if err != nil {
		return fmt.Errorf("sink dir: create temp file: %w", err)
	}
	tmpPath := f.Name()

	if p.Body != nil {
		if _, copyErr := io.Copy(f, p.Body); copyErr != nil {
			return errors.Join(
				fmt.Errorf("sink dir: write payload: %w", copyErr),
				cleanupTempFile(f, tmpPath),
			)
		}
	}

	if syncErr := f.Sync(); syncErr != nil {
		return errors.Join(
			fmt.Errorf("sink dir: sync temp file: %w", syncErr),
			cleanupTempFile(f, tmpPath),
		)
	}

	if closeErr := f.Close(); closeErr != nil {
		return errors.Join(
			fmt.Errorf("sink dir: close temp file: %w", closeErr),
			os.Remove(tmpPath),
		)
	}

	if renameErr := os.Rename(tmpPath, finalPath); renameErr != nil {
		return errors.Join(
			fmt.Errorf("sink dir: rename temp file: %w", renameErr),
			os.Remove(tmpPath),
		)
	}

	return s.pruneFeedFiles(p.FeedType)
}

func (s *DirSink) nextStamp() (int64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return time.Now().UTC().UnixMilli(), s.seq
}

func (s *DirSink) pruneFeedFiles(feed FeedType) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("sink dir: read dir for prune: %w", err)
	}

	prefix := string(feed) + "_"
	matched := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, dirPayloadSuffix) {
			matched = append(matched, name)
		}
	}

	if len(matched) <= s.maxFilesPerFeed {
		return nil
	}

	slices.Sort(matched)
	excess := matched[:len(matched)-s.maxFilesPerFeed]
	var removeErrs []error
	for _, name := range excess {
		rmErr := os.Remove(filepath.Join(s.dir, filepath.Base(name)))
		if rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			removeErrs = append(removeErrs, fmt.Errorf("sink dir: remove %s: %w", name, rmErr))
		}
	}
	return errors.Join(removeErrs...)
}

func cleanupTempFile(f *os.File, tmpPath string) error {
	return errors.Join(f.Close(), os.Remove(tmpPath))
}
