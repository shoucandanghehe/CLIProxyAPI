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

type codexSessionRetry struct {
	attempt int
	waited  time.Duration
	lastErr error
}

func (r *codexSessionRetry) wait(ctx context.Context, m *Manager, auth *Auth, key codexSessionKey) error {
	if key.session == "" && r.lastErr == nil {
		return nil
	}
	retries, _, budget := m.retrySettings()
	if r.lastErr != nil && (key.session == "" || !RequestRetryRoundAllowed(auth, r.attempt, retries)) {
		return wrapRequestStopError(annotateTrustedRetryAfterByHint(r.lastErr))
	}
	clock := m.getContinuityClock()
	for {
		m.mu.RLock()
		until := m.codexSessionCooldowns[key]
		m.mu.RUnlock()
		delay := until.Sub(clock.Now())
		if delay <= 0 {
			return ctx.Err()
		}
		if delay > budget-r.waited {
			err := r.lastErr
			if err == nil {
				err = &Error{HTTPStatus: http.StatusTooManyRequests, Code: transientRateLimitErrorCode, Message: "Codex session is rate limited"}
			}
			return wrapRequestStopError(withTrustedRetryAfter(err, &delay))
		}
		cliproxyexecutor.NotifyContinuityWaitStart(ctx)
		err := clock.Wait(ctx, delay)
		cliproxyexecutor.NotifyContinuityWaitEnd(ctx)
		if err != nil {
			return err
		}
		r.waited += delay
	}
}
