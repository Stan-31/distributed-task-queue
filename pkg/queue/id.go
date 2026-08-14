package queue

import (
	"crypto/rand"
	"encoding/hex"
)

// NewID returns a random 128-bit hex string, used for lease IDs and
// generated idempotency keys.
func NewID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
