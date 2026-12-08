package core

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"
)

var ErrIdempotencyConflict = errors.New("idempotency_key was already used for a different request")

func requestFingerprint(msg proto.Message) [32]byte {
	data, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	return sha256.Sum256(data)
}

func keyedRunID(operation, key string) string {
	hash := sha256.Sum256([]byte(operation + "\x00" + key))
	hash[6] = hash[6]&0x0f | 0x80
	hash[8] = hash[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", hash[:4], hash[4:6], hash[6:8], hash[8:10], hash[10:16])
}
