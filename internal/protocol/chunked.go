package protocol

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/ngntu10/Go-S3-Engine/internal/blob"
)

var chunkCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// IsAWSChunked reports whether r uses AWS chunked streaming encoding.
func IsAWSChunked(r *http.Request) bool {
	if strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return true
	}
	for _, enc := range r.Header.Values("Content-Encoding") {
		if strings.Contains(strings.ToLower(enc), "aws-chunked") {
			return true
		}
	}
	return false
}

// awsChunkedReader decodes AWS chunked framing with O(1) memory and validates
// optional trailing checksums (crc32c, crc32, sha256) at EOF before Put commits.
type awsChunkedReader struct {
	br          *bufio.Reader
	remaining   int64
	done        bool
	crc32c      hash.Hash32
	crc32ieee   hash.Hash32
	sha256Hash  hash.Hash
}

func newAWSChunkedReader(r io.Reader) *awsChunkedReader {
	return &awsChunkedReader{
		br:         bufio.NewReaderSize(r, 64*1024),
		crc32c:     crc32.New(chunkCastagnoli),
		crc32ieee:  crc32.NewIEEE(),
		sha256Hash: sha256.New(),
	}
}

func (c *awsChunkedReader) Read(p []byte) (int, error) {
	if c.done {
		return 0, io.EOF
	}

	if c.remaining == 0 {
		size, err := c.readChunkHeader()
		if err != nil {
			return 0, err
		}
		if size == 0 {
			if err := c.readAndVerifyTrailers(); err != nil {
				return 0, err
			}
			c.done = true
			return 0, io.EOF
		}
		c.remaining = size
	}

	toRead := len(p)
	if int64(toRead) > c.remaining {
		toRead = int(c.remaining)
	}

	n, err := c.br.Read(p[:toRead])
	if n > 0 {
		chunk := p[:n]
		_, _ = c.crc32c.Write(chunk)
		_, _ = c.crc32ieee.Write(chunk)
		_, _ = c.sha256Hash.Write(chunk)
		c.remaining -= int64(n)
		if c.remaining == 0 {
			if crlfErr := c.consumeCRLF(); crlfErr != nil {
				return n, crlfErr
			}
		}
	}
	if err == io.EOF && c.remaining > 0 {
		return n, blob.ErrIncompleteBody
	}
	return n, err
}

func (c *awsChunkedReader) readChunkHeader() (int64, error) {
	line, err := c.br.ReadString('\n')
	if err != nil {
		if err == io.EOF {
			return 0, blob.ErrIncompleteBody
		}
		return 0, err
	}
	line = strings.TrimRight(line, "\r\n")
	// Format: "<hex-size>[;chunk-signature=<hex>]"
	sizeHex, _, _ := strings.Cut(line, ";")
	sizeHex = strings.TrimSpace(sizeHex)
	if sizeHex == "" {
		return 0, blob.ErrIncompleteBody
	}
	size, err := strconv.ParseInt(sizeHex, 16, 64)
	if err != nil || size < 0 {
		return 0, fmt.Errorf("%w: invalid aws-chunked size %q", blob.ErrIncompleteBody, sizeHex)
	}
	return size, nil
}

func (c *awsChunkedReader) consumeCRLF() error {
	b1, err := c.br.ReadByte()
	if err != nil {
		return blob.ErrIncompleteBody
	}
	if b1 == '\r' {
		b2, err := c.br.ReadByte()
		if err != nil || b2 != '\n' {
			return blob.ErrIncompleteBody
		}
		return nil
	}
	if b1 == '\n' {
		return nil
	}
	return blob.ErrIncompleteBody
}

func (c *awsChunkedReader) readAndVerifyTrailers() error {
	for {
		line, err := c.br.ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			return nil
		}
		k, v, ok := strings.Cut(trimmed, ":")
		if ok {
			if err := c.verifyTrailerChecksum(strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v)); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}

func (c *awsChunkedReader) verifyTrailerChecksum(name, b64Val string) error {
	switch name {
	case "x-amz-checksum-crc32c":
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], c.crc32c.Sum32())
		if base64.StdEncoding.EncodeToString(sum[:]) != b64Val {
			return blob.ErrBadDigest
		}
	case "x-amz-checksum-crc32":
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], c.crc32ieee.Sum32())
		if base64.StdEncoding.EncodeToString(sum[:]) != b64Val {
			return blob.ErrBadDigest
		}
	case "x-amz-checksum-sha256":
		got := base64.StdEncoding.EncodeToString(c.sha256Hash.Sum(nil))
		if got != b64Val {
			return blob.ErrBadDigest
		}
	}
	return nil
}
