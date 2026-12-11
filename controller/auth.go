package controller

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// RoleOperator may open and drive a run, and may read it.
	RoleOperator = "operator"
	// RoleViewer may read run phase.
	RoleViewer = "viewer"
	// RoleWorker may register, heartbeat, and upload evidence.
	RoleWorker = "worker"
	// RoleJoin may only register, and only for the run named by its subject.
	// The controller answers with a worker token for the registering
	// instance, so a fleet can share one join token without any pod holding
	// the secret or a token for another pod.
	RoleJoin = "join"

	ActionOpen      = "open"
	ActionStart     = "start"
	ActionPause     = "pause"
	ActionResume    = "resume"
	ActionAbort     = "abort"
	ActionFinish    = "finish"
	ActionFail      = "fail"
	ActionRead      = "read"
	ActionRegister  = "register"
	ActionHeartbeat = "heartbeat"
	ActionUpload    = "upload"
)

var (
	errBadToken     = errors.New("bad token")
	errUnauthorized = errors.New("unauthorized")
)

// Identity is a parsed caller. The zero value is unauthorized.
type Identity struct {
	Role    string
	Subject string
}

// Limits caps workers, virtual users, and hard-end duration.
// A zero field is unset and is not a failure.
type Limits struct {
	MaxWorkers      int
	MaxVirtualUsers uint64
	MaxDuration     time.Duration
}

var roleActions = map[string][]string{
	RoleOperator: {ActionOpen, ActionStart, ActionPause, ActionResume, ActionAbort, ActionFinish, ActionFail, ActionRead, ActionRegister, ActionUpload},
	RoleViewer:   {ActionRead},
	RoleWorker:   {ActionRegister, ActionHeartbeat, ActionUpload},
	RoleJoin:     {ActionRegister},
}

// IssueToken returns role:subject:hex for tests and workers.
// hex is lowercase HMAC-SHA256 keyed by secret over role|subject.
func IssueToken(secret, role, subject string) string {
	sum := tokenMAC(secret, role, subject)
	return role + ":" + subject + ":" + hex.EncodeToString(sum[:])
}

// ParseToken checks an ASCII token. Empty secret, empty token, an unknown
// role, or a bad MAC returns an error that does not include the secret.
func ParseToken(secret, token string) (Identity, error) {
	if secret == "" || token == "" {
		return Identity{}, errBadToken
	}
	role, subject, mac, ok := splitToken(token)
	if !ok || !macEqual(secret, role, subject, mac) {
		return Identity{}, errBadToken
	}
	if _, known := roleActions[role]; !known {
		return Identity{}, errBadToken
	}
	return Identity{Role: role, Subject: subject}, nil
}

// Authorize returns an error when id is zero or its role omits action.
func Authorize(id Identity, action string) error {
	if id.Role == "" {
		return errUnauthorized
	}
	for _, allowed := range roleActions[id.Role] {
		if allowed == action {
			return nil
		}
	}
	return errUnauthorized
}

// CheckLimits fails when a positive limit is exceeded.
func CheckLimits(limits Limits, workers int, virtualUsers uint64, duration time.Duration) error {
	if limits.MaxWorkers > 0 && workers > limits.MaxWorkers {
		return fmt.Errorf("controller: workers %d exceed limit %d", workers, limits.MaxWorkers)
	}
	if limits.MaxVirtualUsers > 0 && virtualUsers > limits.MaxVirtualUsers {
		return fmt.Errorf("controller: virtual users %d exceed limit %d", virtualUsers, limits.MaxVirtualUsers)
	}
	if limits.MaxDuration > 0 && duration > limits.MaxDuration {
		return fmt.Errorf("controller: duration %s exceeds limit %s", duration, limits.MaxDuration)
	}
	return nil
}

// tokenMAC is HMAC-SHA256(secret, role|subject). A bare hash of
// secret|role|subject is open to length extension, which would let a holder of
// one token mint valid tokens for longer subjects without the secret.
func tokenMAC(secret, role, subject string) [32]byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(role + "|" + subject))
	var out [32]byte
	copy(out[:], mac.Sum(nil))
	return out
}

func macEqual(secret, role, subject, hexMAC string) bool {
	sum := tokenMAC(secret, role, subject)
	got, err := hex.DecodeString(hexMAC)
	if err != nil || len(got) != len(sum) {
		subtle.ConstantTimeCompare(sum[:], sum[:])
		return false
	}
	return subtle.ConstantTimeCompare(got, sum[:]) == 1
}

func splitToken(token string) (role, subject, mac string, ok bool) {
	i := strings.IndexByte(token, ':')
	j := strings.LastIndexByte(token, ':')
	if i <= 0 || j <= i || j >= len(token)-1 {
		return "", "", "", false
	}
	return token[:i], token[i+1 : j], token[j+1:], true
}
