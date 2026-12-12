package executor

import (
	"context"
	"net/http"
	"net/textproto"
	"sort"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func (e *CodexWebsocketsExecutor) prepareSessionInstructions(ctx context.Context, doc *ojson.Doc, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, sess *codexWebsocketSession, wsURL string, useSIWC bool) (helps.CodexInstructionTurn, error) {
	// A fresh HTTP-to-WS connection cannot resume a previous socket's response.
	// Match HTTP cleanup before payload rules so explicit overrides still win.
	if sess != nil && sess.ephemeral && !cliproxyexecutor.DownstreamWebsocket(ctx) && codexHTTPToWebsocketsEnabled(auth) {
		_ = doc.Delete("previous_response_id")
	}
	if sess == nil || opts.SourceFormat != sdktranslator.FormatOpenAIResponse {
		return helps.PrepareCodexSessionInstructions(ctx, doc, req, opts, nil, nil, false)
	}
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	conn, _ := existingWebsocketSessionConn(sess, authID, wsURL, executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth), useSIWC)
	return helps.PrepareCodexSessionInstructions(ctx, doc, req, opts, &sess.sessionInstructions, conn, false)
}

func applyCodexPromptCacheHeaders(from sdktranslator.Format, req cliproxyexecutor.Request, rawJSON []byte) ([]byte, http.Header) {
	body, headers, _ := applyCodexPromptCacheHeadersWithContext(context.Background(), from, req, rawJSON)
	return body, headers
}

func applyCodexPromptCacheHeadersWithContext(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, rawJSON []byte, headerSets ...http.Header) ([]byte, http.Header, error) {
	headers := http.Header{}
	if len(rawJSON) == 0 {
		return rawJSON, headers, nil
	}
	doc := ojson.NewDoc(rawJSON)
	headers, changed, err := applyCodexPromptCacheHeadersWithContextDoc(ctx, from, req, doc, headerSets...)
	if err != nil || !changed {
		return rawJSON, headers, err
	}
	return doc.Bytes(), headers, nil
}

func applyCodexPromptCacheHeadersWithContextDoc(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, doc *ojson.Doc, headerSets ...http.Header) (http.Header, bool, error) {
	headers := http.Header{}
	if doc == nil || doc.Len() == 0 {
		return headers, false, nil
	}

	var requestHeaders http.Header
	if len(headerSets) > 0 {
		requestHeaders = headerSets[0]
	}
	cacheID, errCache := codexPromptCacheID(ctx, from, req, doc, requestHeaders)
	if errCache != nil {
		return nil, false, errCache
	}
	changed := false
	if cacheID != "" {
		changed = helps.SetStringIfDifferentDoc(doc, "prompt_cache_key", cacheID)
		headers.Set("Session-Id", cacheID)
	}
	return headers, changed, nil
}

func applyCodexWebsocketHeaders(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, token string, cfg *config.Config, nativeRequest bool, clientHeaders ...http.Header) http.Header {
	if headers == nil {
		headers = http.Header{}
	}
	if strings.TrimSpace(token) != "" {
		headers.Set("Authorization", "Bearer "+token)
	} else {
		headers.Del("Authorization")
	}

	var ginHeaders http.Header
	if len(clientHeaders) > 0 && clientHeaders[0] != nil {
		ginHeaders = clientHeaders[0].Clone()
	} else if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil && ginCtx.Request != nil {
		ginHeaders = ginCtx.Request.Header.Clone()
	}

	if codexUseSIWCForRequest(ctx, auth, clientHeaders...) {
		sessionID := codexSessionHeaderValue(headers)
		if sessionID == "" {
			sessionID = codexSessionHeaderValue(ginHeaders)
		}
		if sessionID != "" {
			headers.Del("Session-Id")
			setHeaderCasePreserved(headers, "session_id", sessionID)
			headers.Set("X-Client-Request-Id", sessionID)
		} else {
			misc.EnsureHeader(headers, ginHeaders, "X-Client-Request-Id", "")
		}
		headers.Set("User-Agent", codexSIWCUserAgent(cfg))
		betaHeader := strings.TrimSpace(headers.Get("OpenAI-Beta"))
		if betaHeader == "" && ginHeaders != nil {
			betaHeader = strings.TrimSpace(ginHeaders.Get("OpenAI-Beta"))
		}
		if betaHeader == "" || !strings.Contains(betaHeader, "responses_websockets=") {
			betaHeader = codexResponsesWebsocketBetaHeaderValue
		}
		headers.Set("OpenAI-Beta", betaHeader)
		var attrs map[string]string
		if auth != nil {
			attrs = auth.Attributes
		}
		req := (&http.Request{Header: headers}).WithContext(ctx)
		util.ApplyCustomHeadersFromAttrs(req, attrs, ginHeaders)
		return headers
	}

	isAPIKey := codexAuthUsesAPIKey(auth)
	cfgUserAgent, cfgBetaFeatures := codexHeaderDefaults(cfg, auth)
	if headerValueCaseInsensitive(headers, "x-codex-beta-features") == "" {
		if val := headerValueCaseInsensitive(ginHeaders, "x-codex-beta-features"); val != "" {
			headers.Set("x-codex-beta-features", val)
		} else if cfgBetaFeatures != "" {
			headers.Set("x-codex-beta-features", cfgBetaFeatures)
		}
	}
	applyCodexClientHeaders(headers, ginHeaders)
	misc.EnsureHeader(headers, ginHeaders, "x-responsesapi-include-timing-metrics", "")
	if nativeRequest {
		misc.EnsureHeader(headers, ginHeaders, codexResponsesLiteHeader, "")
	}
	if isAPIKey {
		ensureHeaderWithPriority(headers, ginHeaders, "User-Agent", "", "")
	} else {
		ensureHeaderWithConfigPrecedence(headers, ginHeaders, "User-Agent", cfgUserAgent, codexUserAgent)
	}

	betaHeader := strings.TrimSpace(headers.Get("OpenAI-Beta"))
	if betaHeader == "" && ginHeaders != nil {
		betaHeader = strings.TrimSpace(ginHeaders.Get("OpenAI-Beta"))
	}
	if betaHeader == "" || !strings.Contains(betaHeader, "responses_websockets=") {
		betaHeader = codexResponsesWebsocketBetaHeaderValue
	}
	headers.Set("OpenAI-Beta", betaHeader)
	if nativeRequest && isCodexCloakingDisabled(cfg, auth) {
		headers.Del("Session-Id")
		for key, values := range ginHeaders {
			switch strings.ToLower(key) {
			case "session-id", "session_id", "conversation_id", "x-codex-routing-hint":
				deleteHeaderCaseInsensitive(headers, key)
				headers[key] = append([]string(nil), values...)
			}
		}
	} else if sessionID := codexSessionHeaderValue(ginHeaders); sessionID != "" {
		headers.Set("Session-Id", sessionID)
	} else if headers.Get("Session-Id") == "" && strings.Contains(headers.Get("User-Agent"), "Mac OS") {
		headers.Set("Session-Id", uuid.NewString())
	}
	if originator := strings.TrimSpace(ginHeaders.Get("Originator")); originator != "" {
		headers.Set("Originator", originator)
	} else if !isAPIKey {
		headers.Set("Originator", codexOriginator)
	}
	if !isAPIKey {
		if auth != nil && auth.Metadata != nil {
			if accountID, ok := auth.Metadata["account_id"].(string); ok {
				if trimmed := strings.TrimSpace(accountID); trimmed != "" {
					setHeaderCasePreserved(headers, "ChatGPT-Account-ID", trimmed)
				}
			}
		}
	}

	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	req := (&http.Request{Header: headers}).WithContext(ctx)
	util.ApplyCustomHeadersFromAttrs(req, attrs, ginHeaders)
	applyCodexCloakingHeaders(headers, cfg, auth)

	return headers
}

func codexSessionHeaderValue(headers http.Header) string {
	for _, key := range []string{"Session-Id", "session_id"} {
		if value := strings.TrimSpace(headerValueCaseInsensitive(headers, key)); value != "" {
			return value
		}
	}
	return ""
}

func codexAuthUsesAPIKey(auth *cliproxyauth.Auth) bool {
	if auth == nil {
		return false
	}
	if auth.AuthKind() == cliproxyauth.AuthKindAPIKey {
		return true
	}
	if auth.Attributes != nil {
		return strings.TrimSpace(auth.Attributes["api_key"]) != ""
	}
	return false
}

func ensureHeaderCasePreserved(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(headerValueCaseInsensitive(target, key)) != "" {
		return
	}
	if source != nil {
		if val := strings.TrimSpace(headerValueCaseInsensitive(source, key)); val != "" {
			setHeaderCasePreserved(target, key, val)
			return
		}
	}
	if val := strings.TrimSpace(configValue); val != "" {
		setHeaderCasePreserved(target, key, val)
		return
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		setHeaderCasePreserved(target, key, val)
	}
}

func setHeaderCasePreserved(headers http.Header, key string, value string) {
	if headers == nil {
		return
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" {
		return
	}
	deleteHeaderCaseInsensitive(headers, key)
	headers[key] = []string{value}
}

func headerValueCaseInsensitive(headers http.Header, key string) string {
	key = strings.TrimSpace(key)
	if headers == nil || key == "" {
		return ""
	}
	if val := strings.TrimSpace(headers.Get(key)); val != "" {
		return val
	}
	for existingKey, values := range headers {
		if !strings.EqualFold(existingKey, key) {
			continue
		}
		for _, value := range values {
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func deleteHeaderCaseInsensitive(headers http.Header, key string) {
	for existingKey := range headers {
		if strings.EqualFold(existingKey, key) {
			delete(headers, existingKey)
		}
	}
}

func codexHeaderDefaults(cfg *config.Config, auth *cliproxyauth.Auth) (string, string) {
	if cfg == nil || auth == nil || codexAuthUsesAPIKey(auth) {
		return "", ""
	}
	return strings.TrimSpace(cfg.CodexHeaderDefaults.UserAgent), strings.TrimSpace(cfg.CodexHeaderDefaults.BetaFeatures)
}

// ensureMultiValueHeader copies all non-empty trimmed values for key from source
// into target under the canonical header name, preserving repeated header lines.
func ensureMultiValueHeader(target http.Header, source http.Header, key string) {
	key = strings.TrimSpace(key)
	if target == nil || source == nil || key == "" {
		return
	}
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
	matchingKeys := make([]string, 0, 1)
	for existingKey := range source {
		if strings.EqualFold(existingKey, key) {
			matchingKeys = append(matchingKeys, existingKey)
		}
	}
	if len(matchingKeys) == 0 {
		return
	}
	if len(matchingKeys) > 1 {
		sort.Slice(matchingKeys, func(i, j int) bool {
			if matchingKeys[i] == matchingKeys[j] {
				return false
			}
			if matchingKeys[i] == canonicalKey {
				return true
			}
			if matchingKeys[j] == canonicalKey {
				return false
			}
			return matchingKeys[i] < matchingKeys[j]
		})
	}
	values := make([]string, 0, len(source[matchingKeys[0]]))
	for _, existingKey := range matchingKeys {
		for _, raw := range source[existingKey] {
			if trimmed := strings.TrimSpace(raw); trimmed != "" {
				values = append(values, trimmed)
			}
		}
	}
	if len(values) == 0 {
		return
	}
	deleteHeaderCaseInsensitive(target, key)
	for _, val := range values {
		target.Add(canonicalKey, val)
	}
}

func ensureHeaderWithPriority(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(target.Get(key)) != "" {
		return
	}
	if source != nil {
		if val := strings.TrimSpace(source.Get(key)); val != "" {
			target.Set(key, val)
			return
		}
	}
	if val := strings.TrimSpace(configValue); val != "" {
		target.Set(key, val)
		return
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		target.Set(key, val)
	}
}

func ensureHeaderWithConfigPrecedence(target http.Header, source http.Header, key, configValue, fallbackValue string) {
	if target == nil {
		return
	}
	if strings.TrimSpace(target.Get(key)) != "" {
		return
	}
	if val := strings.TrimSpace(configValue); val != "" {
		target.Set(key, val)
		return
	}
	if source != nil {
		if val := strings.TrimSpace(source.Get(key)); val != "" {
			target.Set(key, val)
			return
		}
	}
	if val := strings.TrimSpace(fallbackValue); val != "" {
		target.Set(key, val)
	}
}
