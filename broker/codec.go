package broker

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
)

// compressThreshold is the byte size at or above which encode() gzips the
// payload. Below it, JSON ships as-is — gzip framing isn't worth the CPU.
const compressThreshold = 4096

var gzipMagic = []byte{0x1f, 0x8b}

// encode marshals v to JSON and gzip-compresses the result if it meets the
// threshold. The receiving end uses decode() to transparently handle either
// shape (sniffs gzip magic bytes).
func encode(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) < compressThreshold {
		return raw, nil
	}

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(raw); err != nil {
		return nil, fmt.Errorf("gzip write: %w", err)
	}
	if err := gz.Close(); err != nil {
		return nil, fmt.Errorf("gzip close: %w", err)
	}
	return buf.Bytes(), nil
}

// decode unmarshals data into v, gunzipping first if data starts with the gzip
// magic bytes. Lets receivers handle both compressed and uncompressed payloads.
func decode(data []byte, v any) error {
	plain, err := decompress(data)
	if err != nil {
		return err
	}
	return json.Unmarshal(plain, v)
}

// decompress returns the gunzipped bytes if data is gzip-framed, otherwise
// returns data unchanged. Used at the wire boundary before any JSON parsing.
func decompress(data []byte) ([]byte, error) {
	if !isGzip(data) {
		return data, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("gzip reader: %w", err)
	}
	defer gz.Close()
	plain, err := io.ReadAll(gz)
	if err != nil {
		return nil, fmt.Errorf("gzip read: %w", err)
	}
	return plain, nil
}

func isGzip(data []byte) bool {
	return len(data) >= 2 && bytes.Equal(data[:2], gzipMagic)
}
