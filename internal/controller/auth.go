package controller

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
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

// Errors the token checks return, for callers that tell them apart with
// errors.Is. Neither ever carries the token or the secret.
var (
	// ErrBadToken: the token is missing, malformed, expired, or not
	// signed with the secret.
	ErrBadToken = errors.New("bad token")
	// ErrUnauthorized: the token is good, but its role may not take the
	// action, or it is scoped to another run.
	ErrUnauthorized = errors.New("unauthorized")
)

// Identity is a parsed caller. The zero value is unauthorized.
type Identity struct {
	Role    string
	Subject string
	// Run, when set, is the only run the token is good for. Worker tokens
	// the controller mints at registration carry it, and an expiry.
	Run    string
	Expiry time.Time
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

// IssueScopedToken returns a token for role and subject that is good only
// for run and only until expiry. The run and expiry are signed with the
// subject, so neither can be changed without the secret.
func IssueScopedToken(secret, role, subject, run string, expiry time.Time) string {
	return IssueToken(secret, role, subject+scopeSep+run+scopeSep+fmt.Sprint(expiry.Unix()))
}

// MinSecretBytes is the shortest auth secret the controller accepts. Every
// token is an HMAC keyed by it, so a short secret is a guessable one.
const MinSecretBytes = 32

// DefaultJoinTTL is how long a join token stays good when no TTL is given.
const DefaultJoinTTL = 24 * time.Hour

// CheckSecret rejects an auth secret too short to key token MACs safely.
// The error never includes the secret.
func CheckSecret(secret string) error {
	if len(secret) < MinSecretBytes {
		return fmt.Errorf("auth secret is %d bytes; it must be at least %d (for example: openssl rand -hex 32)", len(secret), MinSecretBytes)
	}
	return nil
}

// NewJoinNonce returns a random per-run nonce for IssueJoinToken.
func NewJoinNonce() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("join nonce: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// IssueJoinToken returns a join token good only for run, only until expiry,
// and only at a controller started with the same nonce (Options.JoinNonce).
// The nonce is the token's subject; run and expiry are signed with it, so a
// token minted for an earlier run of the same name, or one that has expired,
// is refused.
func IssueJoinToken(secret, run, nonce string, expiry time.Time) string {
	return IssueScopedToken(secret, RoleJoin, nonce, run, expiry)
}

// scopeSep separates a scoped token's subject, run and expiry. Worker ids
// and run ids never contain it.
const scopeSep = "|"

// ParseToken checks an ASCII token. Empty secret, empty token, an unknown
// role, or a bad MAC returns an error that does not include the secret.
func ParseToken(secret, token string) (Identity, error) {
	if secret == "" || token == "" {
		return Identity{}, ErrBadToken
	}
	role, subject, mac, ok := splitToken(token)
	if !ok || !macEqual(secret, role, subject, mac) {
		return Identity{}, ErrBadToken
	}
	if _, known := roleActions[role]; !known {
		return Identity{}, ErrBadToken
	}
	id := Identity{Role: role, Subject: subject}
	if parts := strings.Split(subject, scopeSep); len(parts) == 3 {
		var exp int64
		if _, err := fmt.Sscan(parts[2], &exp); err != nil || exp <= 0 {
			return Identity{}, ErrBadToken
		}
		id = Identity{Role: role, Subject: parts[0], Run: parts[1], Expiry: time.Unix(exp, 0)}
		if time.Now().After(id.Expiry) {
			return Identity{}, ErrBadToken
		}
	} else if len(parts) != 1 {
		return Identity{}, ErrBadToken
	}
	return id, nil
}

// Authorize returns an error when id is zero or its role omits action.
func Authorize(id Identity, action string) error {
	if id.Role == "" {
		return ErrUnauthorized
	}
	if slices.Contains(roleActions[id.Role], action) {
		return nil
	}
	return ErrUnauthorized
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

// TokenWorkerID is the worker id a worker token registers as: its subject,
// without the run and expiry of a scoped token. It is "" for a join token
// (the worker names itself) or a token it cannot parse. The MAC is not
// checked, and the result never includes it.
func TokenWorkerID(token string) string {
	role, sub, _, ok := splitToken(token)
	if !ok || sub == "" || role == RoleJoin {
		return ""
	}
	sub, _, _ = strings.Cut(sub, scopeSep)
	return sub
}

// TokenRun is the run a scoped token (join, or a worker, viewer or
// operator token minted for one run) is good for, or "" for an unscoped
// token or one it cannot parse. The MAC is not checked: a multi-run
// controller routes a call by it and then checks the token against that
// run's own secret, and a worker takes its run id from it.
func TokenRun(token string) string {
	_, sub, _, ok := splitToken(token)
	if !ok {
		return ""
	}
	parts := strings.Split(sub, scopeSep)
	if len(parts) != 3 {
		return ""
	}
	return parts[1]
}

func splitToken(token string) (role, subject, mac string, ok bool) {
	i := strings.IndexByte(token, ':')
	j := strings.LastIndexByte(token, ':')
	if i <= 0 || j <= i || j >= len(token)-1 {
		return "", "", "", false
	}
	return token[:i], token[i+1 : j], token[j+1:], true
}
