// Package canonical defines deterministic protobuf encoding and SHA-256
// content digests for plan.v0 Plan messages (see contracts/plan/v0/spec.md).
package canonical

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"google.golang.org/protobuf/proto"
)

var marshalOpts = proto.MarshalOptions{Deterministic: true}

// CanonicalBytes returns the deterministic protobuf encoding of plan with
// header.content_digest cleared.
func CanonicalBytes(plan *planv0.Plan) ([]byte, error) {
	if plan == nil {
		return nil, fmt.Errorf("canonical: nil plan")
	}
	cloned := proto.Clone(plan).(*planv0.Plan)
	if cloned.Header == nil {
		cloned.Header = &planv0.Header{}
	}
	cloned.Header.ContentDigest = nil
	return marshalOpts.Marshal(cloned)
}

// Digest computes SHA-256 over CanonicalBytes.
func Digest(plan *planv0.Plan) ([32]byte, error) {
	b, err := CanonicalBytes(plan)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(b), nil
}

// DigestHex returns the lowercase hex encoding of Digest.
func DigestHex(plan *planv0.Plan) (string, error) {
	d, err := Digest(plan)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(d[:]), nil
}
