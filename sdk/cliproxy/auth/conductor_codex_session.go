package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

type codexSessionKey struct {
	auth, model, caller, session string
}

func (m *Manager) codexSessionKey(provider, authID, model string, opts cliproxyexecutor.Options) codexSessionKey {
	if provider != "codex" {
		return codexSessionKey{}
	}
	affinity, ok := m.Selector().(*SessionAffinitySelector)
	if !ok || !affinity.quotaOnlyFailover {
		return codexSessionKey{}
	}
	return codexSessionKey{
		auth: authID, model: canonicalModelKey(model),
		caller:  sessionMetadataString(opts.Metadata, cliproxyexecutor.CallerScopeMetadataKey),
		session: sessionMetadataString(opts.Metadata, cliproxyexecutor.CanonicalSessionIDMetadataKey),
	}
}

func isCodexSessionLimit(result Result) bool {
	if result.CredentialScope || statusCodeFromResult(result.Error) != http.StatusTooManyRequests || shouldSkipCredentialCooldown(result.Error) || result.Error.Code == ErrorCodeForceCooldown {
		return false
	}
	if isTransientRateLimitResultError(result.Error) {
		return true
	}
	body := ojson.Parse(result.Error.Message)
	limited := result.Error.Code == "rate_limit_exceeded"
	for _, path := range []string{"error", "body.error", "response.error", ""} {
		item := body
		if path != "" {
			item = body.Get(path)
		}
		if strings.EqualFold(item.Get("type").String(), "usage_limit_reached") {
			return false
		}
		if item.Get("code").String() == "rate_limit_exceeded" || item.Get("type").String() == "rate_limit_error" {
			limited = true
		}
	}
	return limited
}

// A rejected turn says nothing about the availability of other sessions on this credential.
func (m *Manager) recordCodexSessionLimit(ctx context.Context, auth *Auth, result Result, attempt int) bool {
	if result.Provider != "codex" || !isCodexSessionLimit(result) {
		return false
	}
	key := m.codexSessionKey(result.Provider, result.AuthID, result.Model, result.Options)
	if key.session == "" || m.cooldownDisabledForAuth(auth) {
		return false
	}
	delay, _ := nextQuotaCooldown(attempt, false)
	if result.RetryAfter != nil {
		delay = *result.RetryAfter
	}
	if delay > 0 {
		until := m.getContinuityClock().Now().Add(delay)
		m.mu.Lock()
		if m.codexSessionCooldowns == nil {
			m.codexSessionCooldowns = make(map[codexSessionKey]time.Time)
		}
		if until.After(m.codexSessionCooldowns[key]) {
			m.codexSessionCooldowns[key] = until
			time.AfterFunc(delay, func() {
				m.mu.Lock()
				if m.codexSessionCooldowns[key] == until {
					delete(m.codexSessionCooldowns, key)
				}
				m.mu.Unlock()
			})
		}
		m.mu.Unlock()
	}
	m.recordAvailabilityNeutralResult(ctx, result)
	return true
}

// Admission uses the latest active session deadline for each credential/model.
// Never write it to Auth.ModelStates: a successful sibling would clear it.
func (m *Manager) codexAdmissionDeadlines() map[codexSessionKey]time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.codexSessionCooldowns) == 0 {
		return nil
	}
	now := time.Now()
	if m.continuityClock != nil {
		now = m.continuityClock.Now()
	}
	deadlines := make(map[codexSessionKey]time.Time)
	for key, until := range m.codexSessionCooldowns {
		scope := codexSessionKey{auth: key.auth, model: key.model}
		if until.After(now) && until.After(deadlines[scope]) {
			deadlines[scope] = until
		}
	}
	return deadlines
}

type codexAdmissionWait struct{ until time.Time }

func (e *codexAdmissionWait) Error() string {
	return "all eligible Codex accounts are temporarily rate limited"
}

func (e *codexAdmissionWait) StatusCode() int { return http.StatusTooManyRequests }

// Keep existing bindings eligible. Only filter the pool used to create a binding,
// before priority, weight accounting, and plugin preferences are applied.
func newSessionCandidates(ctx context.Context, available []*Auth) ([]*Auth, error) {
	states := sessionAffinityAuthStatesFromContext(ctx)
	var earliest time.Time
	var ready []*Auth
	for i, auth := range available {
		until := states[auth.ID].admitAfter
		if until.IsZero() {
			if ready != nil {
				ready = append(ready, auth)
			}
			continue
		}
		if ready == nil {
			ready = make([]*Auth, i, len(available)-1)
			copy(ready, available[:i])
		}
		if earliest.IsZero() || until.Before(earliest) {
			earliest = until
		}
	}
	if ready == nil {
		return available, nil
	}
	if len(ready) == 0 {
		return nil, &codexAdmissionWait{until: earliest}
	}
	return ready, nil
}

type codexSessionRetry struct {
	attempt int
	waited  time.Duration
	lastErr error
}

func (r *codexSessionRetry) wait(ctx context.Context, m *Manager, auth *Auth, key codexSessionKey) error {
	if key.session == "" && r.lastErr == nil {
		return nil
	}
	retries, _, _ := m.retrySettings()
	if r.lastErr != nil && (key.session == "" || !RequestRetryRoundAllowed(auth, r.attempt, retries)) {
		return wrapRequestStopError(annotateTrustedRetryAfterByHint(r.lastErr))
	}
	for {
		m.mu.RLock()
		until := m.codexSessionCooldowns[key]
		m.mu.RUnlock()
		if until.IsZero() || !until.After(m.getContinuityClock().Now()) {
			return ctx.Err()
		}
		if err := r.waitUntil(ctx, m, until); err != nil {
			return err
		}
	}
}

func (r *codexSessionRetry) waitUntil(ctx context.Context, m *Manager, until time.Time) error {
	clock := m.getContinuityClock()
	delay := until.Sub(clock.Now())
	if delay <= 0 {
		return ctx.Err()
	}
	waited := &r.waited
	if session := continuitySessionFromContext(ctx); session != nil {
		waited = &session.codexWaited
	}
	_, _, budget := m.retrySettings()
	remaining := budget - *waited
	if delay > remaining && r.lastErr == nil && remaining > 0 {
		// Recheck admission once at the budget boundary before returning Retry-After.
		delay = remaining
	}
	if delay > remaining {
		err := r.lastErr
		if err == nil {
			err = &Error{HTTPStatus: http.StatusTooManyRequests, Code: transientRateLimitErrorCode, Message: "Codex session is rate limited"}
		}
		return wrapRequestStopError(withTrustedRetryAfter(err, &delay))
	}
	cliproxyexecutor.NotifyContinuityWaitStart(ctx)
	defer cliproxyexecutor.NotifyContinuityWaitEnd(ctx)
	if err := clock.Wait(ctx, delay); err != nil {
		return err
	}
	*waited += delay
	return ctx.Err()
}
