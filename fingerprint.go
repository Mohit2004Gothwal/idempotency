package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
)

// fingerprint hashes the parts of a request that must match across
// retries of the same idempotency key: method, path, and body. A
// mismatch means the client is reusing a key for a logically different
// request, which is a client bug we refuse to paper over.
func fingerprint(method, path string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}
