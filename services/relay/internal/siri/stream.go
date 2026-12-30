// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
)

const (
	streamBufferSize      = 32 << 10
	minCompressedHeadroom = int64(256)
)

var (
	// ErrPayloadTooLarge is returned when an input, compressed, or decompressed
	// SIRI stream exceeds its configured byte limit.
	ErrPayloadTooLarge = errors.New("siri: payload too large")

	// ErrUnsupportedEncoding is returned when a Content-Encoding value is not
	// empty, "identity", "gzip", or "x-gzip".
	ErrUnsupportedEncoding = errors.New("siri: unsupported content encoding")
)

var (
	bufferPool = sync.Pool{
		New: func() any {
			buf := make([]byte, streamBufferSize)
			return &buf
		},
	}
	gzipWriterPool sync.Pool
)

// StreamStats summarizes a bounded streaming pass-through or gzip operation.
type StreamStats struct {
	BytesIn         int64
	BytesOut        int64
	SHA256          string
	ContentEncoding string
	PassedThrough   bool
}

type limitedWriter struct {
	dst     io.Writer
	max     int64
	written int64
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.max-w.written {
		return 0, fmt.Errorf("%w: output exceeded %d bytes", ErrPayloadTooLarge, w.max)
	}
	n, err := w.dst.Write(p)
	w.written += int64(n)
	return n, err
}

func acquireGzipWriter(dst io.Writer) (*gzip.Writer, error) {
	if v := gzipWriterPool.Get(); v != nil {
		if gz, ok := v.(*gzip.Writer); ok {
			gz.Reset(dst)
			return gz, nil
		}
	}
	gz, err := gzip.NewWriterLevel(dst, gzip.BestSpeed)
	if err != nil {
		return nil, fmt.Errorf("siri: create gzip writer: %w", err)
	}
	return gz, nil
}

func normalizeEncoding(raw string) (passThrough bool, err error) {
	enc := strings.ToLower(strings.TrimSpace(raw))
	switch enc {
	case "", "identity":
		return false, nil
	case "gzip", "x-gzip":
		return true, nil
	default:
		return false, fmt.Errorf("%w: %q", ErrUnsupportedEncoding, enc)
	}
}

// StreamPassThroughOrGzip copies src to dst with bounded input and compressed
// output limits, computing the SHA-256 hex digest of the bytes written to dst.
// Pre-gzipped inputs ("gzip", "x-gzip") are passed through verbatim; plain
// inputs ("", "identity") are compressed using a pooled gzip.BestSpeed writer.
func StreamPassThroughOrGzip(ctx context.Context, src io.Reader, srcEncoding string, dst io.Writer, maxInputBytes, maxCompressedBytes int64) (StreamStats, error) {
	if ctx == nil {
		return StreamStats{}, errors.New("siri: context must not be nil")
	}
	if src == nil {
		return StreamStats{}, errors.New("siri: source reader must not be nil")
	}
	if dst == nil {
		return StreamStats{}, errors.New("siri: destination writer must not be nil")
	}
	if maxInputBytes < 0 || maxCompressedBytes < 0 {
		return StreamStats{}, errors.New("siri: byte limits must be non-negative")
	}

	passThrough, err := normalizeEncoding(srcEncoding)
	if err != nil {
		return StreamStats{}, err
	}

	stats := StreamStats{
		ContentEncoding: "gzip",
		PassedThrough:   passThrough,
	}

	inputLimit := maxInputBytes
	if inputLimit < math.MaxInt64 {
		inputLimit++
	}
	limitedSrc := io.LimitReader(src, inputLimit)
	limitedDst := &limitedWriter{dst: dst, max: maxCompressedBytes}
	hasher := sha256.New()
	multiOut := io.MultiWriter(limitedDst, hasher)

	out := multiOut
	var gz *gzip.Writer
	if !passThrough {
		gz, err = acquireGzipWriter(multiOut)
		if err != nil {
			return stats, err
		}
		defer func() {
			gz.Reset(io.Discard)
			gzipWriterPool.Put(gz)
		}()
		out = gz
	}

	var bufPtr *[]byte
	if v := bufferPool.Get(); v != nil {
		if p, ok := v.(*[]byte); ok && p != nil && len(*p) > 0 {
			bufPtr = p
		}
	}
	if bufPtr == nil {
		b := make([]byte, streamBufferSize)
		bufPtr = &b
	}
	defer bufferPool.Put(bufPtr)
	buf := *bufPtr

	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			stats.BytesOut = limitedDst.written
			return stats, ctxErr
		}

		n, readErr := limitedSrc.Read(buf)
		if n > 0 {
			stats.BytesIn += int64(n)
			if stats.BytesIn > maxInputBytes {
				stats.BytesOut = limitedDst.written
				return stats, fmt.Errorf("%w: input exceeded %d bytes", ErrPayloadTooLarge, maxInputBytes)
			}
			if _, writeErr := out.Write(buf[:n]); writeErr != nil {
				stats.BytesOut = limitedDst.written
				return stats, writeErr
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			stats.BytesOut = limitedDst.written
			return stats, readErr
		}
	}

	if gz != nil {
		if closeErr := gz.Close(); closeErr != nil {
			stats.BytesOut = limitedDst.written
			return stats, closeErr
		}
	}

	stats.BytesOut = limitedDst.written
	stats.SHA256 = hex.EncodeToString(hasher.Sum(nil))
	return stats, nil
}

type boundedReader struct {
	src   io.Reader
	limit int64
	read  int64
	label string
}

func (b *boundedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.read > b.limit {
		return 0, fmt.Errorf("%w: %s exceeded %d bytes", ErrPayloadTooLarge, b.label, b.limit)
	}
	remaining := b.limit - b.read
	if remaining <= 0 {
		var probe [1]byte
		n, err := b.src.Read(probe[:])
		if n > 0 {
			b.read += int64(n)
			return 0, fmt.Errorf("%w: %s exceeded %d bytes", ErrPayloadTooLarge, b.label, b.limit)
		}
		if err != nil {
			return 0, err
		}
		return 0, nil
	}
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := b.src.Read(p)
	b.read += int64(n)
	return n, err
}

type boundedReadCloser struct {
	r  boundedReader
	gz *gzip.Reader
}

func (b *boundedReadCloser) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

func (b *boundedReadCloser) Close() error {
	if b.gz != nil {
		return b.gz.Close()
	}
	return nil
}

// maxCompressedInputBytes bounds compressed gzip input to maxDecompressedBytes
// plus 1% deflate expansion overhead and 256 bytes of header/trailer headroom
// (clamped to math.MaxInt64-1).
func maxCompressedInputBytes(maxDecompressedBytes int64) int64 {
	const maxLimit = int64(math.MaxInt64 - 1)
	overhead := maxDecompressedBytes/100 + minCompressedHeadroom
	if maxDecompressedBytes >= maxLimit-overhead {
		return maxLimit
	}
	return maxDecompressedBytes + overhead
}

// OpenDecodedBody returns a bounded io.ReadCloser that optionally decompresses
// gzip/x-gzip streams and fails with ErrPayloadTooLarge if compressed input
// exceeds maxDecompressedBytes plus 1% overhead and 256 bytes of headroom
// (clamped to math.MaxInt64-1) or if decompressed output exceeds
// maxDecompressedBytes. Callers retain ownership of closing r.
func OpenDecodedBody(r io.Reader, contentEncoding string, maxDecompressedBytes int64) (io.ReadCloser, error) {
	if r == nil {
		return nil, errors.New("siri: reader must not be nil")
	}
	if maxDecompressedBytes < 0 {
		return nil, errors.New("siri: maxDecompressedBytes must be non-negative")
	}

	isGzip, err := normalizeEncoding(contentEncoding)
	if err != nil {
		return nil, err
	}

	src := r
	var gz *gzip.Reader
	if isGzip {
		compressed := &boundedReader{
			src:   r,
			limit: maxCompressedInputBytes(maxDecompressedBytes),
			label: "compressed input",
		}
		gz, err = gzip.NewReader(compressed)
		if err != nil {
			return nil, fmt.Errorf("siri: open gzip reader: %w", err)
		}
		src = gz
	}

	return &boundedReadCloser{
		r: boundedReader{
			src:   src,
			limit: maxDecompressedBytes,
			label: "decompressed output",
		},
		gz: gz,
	}, nil
}
