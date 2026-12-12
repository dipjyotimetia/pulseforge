package logging

import (
	"log/slog"
	"regexp"
	"strings"
)

// Redacted replaces a value that must not be logged.
const Redacted = "[REDACTED]"

// tokenRe matches a PulseForge bearer token, role:subject:hex-MAC, as the
// controller issues them (viewer, operator, worker and join tokens). It is
// anchored on the role prefix and the trailing :<64 hex> MAC. The subject
// of a scoped token carries the run id (the plan name), which may hold
// spaces (and, in older plans, colons), so the subject is any run of text
// without a line break or quote, matched non-greedily so it stops at the
// first MAC. Text is only redacted when a role prefix is followed on the
// same line by ":" and 64 hex digits, so ordinary log lines are untouched;
// a line holding both a role word with a colon and a later ":<64 hex>"
// (say "worker:w1 ... sha256:<hex>") is redacted from the role on, which
// errs on the side of hiding a credential. A scoped subject,
// sub|run|expiry, is matched first by its own shape: run ids may hold
// quotes but never "|" or line breaks, so its run part may hold quotes.
var tokenRe = regexp.MustCompile(`\b(?:operator|viewer|worker|join):(?:[^\r\n|"']*\|[^\r\n|]*\|\d+|[^\r\n"']*?):[0-9a-fA-F]{64}\b`)

// bearerRe matches an Authorization header value.
var bearerRe = regexp.MustCompile(`(?i)\bbearer\s+[^\s"']+`)

// Redact replaces credentials in s: PulseForge tokens and "Bearer ..."
// values. It is a safety net; callers do not log credentials to begin with.
func Redact(s string) string {
	if !strings.Contains(s, ":") && !strings.Contains(strings.ToLower(s), "bearer") {
		return s
	}
	s = tokenRe.ReplaceAllString(s, Redacted)
	return bearerRe.ReplaceAllString(s, "Bearer "+Redacted)
}

// sensitiveKey reports whether an attribute key names a credential, whose
// value is dropped whatever it looks like.
func sensitiveKey(k string) bool {
	k = strings.ToLower(k)
	switch k {
	case "token", "secret", "password", "authorization", "auth", "private_key",
		"session_token", "join_token", "worker_token", "viewer_token", "api_key", "nonce", "join_nonce":
		return true
	}
	return strings.HasSuffix(k, "_token") || strings.HasSuffix(k, "_secret") || strings.HasSuffix(k, "_password")
}

// redactAttr is the handlers' ReplaceAttr: it drops credential-named
// attributes and redacts credential-shaped text in every string, message
// included, and in errors.
func redactAttr(_ []string, a slog.Attr) slog.Attr {
	if sensitiveKey(a.Key) {
		return slog.String(a.Key, Redacted)
	}
	switch a.Value.Kind() {
	case slog.KindString:
		if s := a.Value.String(); Redact(s) != s {
			return slog.String(a.Key, Redact(s))
		}
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok && err != nil {
			return slog.String(a.Key, Redact(err.Error()))
		}
	}
	return a
}
