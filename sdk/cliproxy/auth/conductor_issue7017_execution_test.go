package auth

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// End-to-end coverage for issue 7017 across Execute, ExecuteCount and
// ExecuteStream: a typed transient capacity 429 cools only the reporting
// model, and the terminal error carries the trusted Retry-After to clients
// that do not opt into waiting locally.

type issue7017HintError struct {
	msg   string
	hint  *time.Duration
	scope bool
}

func (e issue7017HintError) Error() string              { return e.msg }
func (e issue7017HintError) StatusCode() int            { return http.StatusTooManyRequests }
func (e issue7017HintError) RetryAfter() *time.Duration { return e.hint }
func (e issue7017HintError) IsTransientRateLimit() bool { return true }
func (e issue7017HintError) IsCredentialScoped() bool   { return e.scope }

type issue7017Executor struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (e *issue7017Executor) Identifier() string { return "codex" }

func (e *issue7017Executor) record(auth *Auth) {
	e.mu.Lock()
	e.calls = append(e.calls, auth.ID)
	e.mu.Unlock()
}

func (e *issue7017Executor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.record(auth)
	return cliproxyexecutor.Response{}, e.err
}

func (e *issue7017Executor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	e.record(auth)
	return nil, e.err
}

func (e *issue7017Executor) CountTokens(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.record(auth)
	return cliproxyexecutor.Response{}, e.err
}

func (*issue7017Executor) Refresh(_ context.Context, auth *Auth) (*Auth, error) { return auth, nil }

func (*issue7017Executor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func (e *issue7017Executor) callIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.calls...)
}

func registerRetryRoundLocalAuthsSkipCoolingOverride(t *testing.T, manager *Manager, authIDs ...string) {
	t.Helper()
	reg := registry.GetGlobalRegistry()
	for _, id := range authIDs {
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-6.1-sol"}, {ID: "gpt-6-astra"}})
		t.Cleanup(func() { reg.UnregisterClient(id) })
		if _, errRegister := manager.Register(WithSkipPersist(context.Background()), &Auth{
			ID:       id,
			Provider: "codex",
			Metadata: map[string]any{"type": "codex"},
		}); errRegister != nil {
			t.Fatalf("register %s: %v", id, errRegister)
		}
	}
}

func issue7017Setup(t *testing.T, retry int, maxWait time.Duration, execErr error, authIDs ...string) (*Manager, *issue7017Executor) {
	t.Helper()
	withQuotaCooldownEnabled(t)
	manager := NewManager(nil, nil, nil)
	manager.SetRetryConfig(retry, maxWait, 0)
	executor := &issue7017Executor{err: execErr}
	manager.RegisterExecutor(executor)
	reg := registry.GetGlobalRegistry()
	for _, id := range authIDs {
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-6.1-sol"}, {ID: "gpt-6-astra"}})
		t.Cleanup(func() { reg.UnregisterClient(id) })
		if _, errRegister := manager.Register(WithSkipPersist(context.Background()), &Auth{
			ID:       id,
			Provider: "codex",
			Metadata: map[string]any{"type": "codex"},
		}); errRegister != nil {
			t.Fatalf("register %s: %v", id, errRegister)
		}
	}
	return manager, executor
}

type sessionWaitStarted chan struct{}

func (s sessionWaitStarted) OnContinuityWaitStart() { close(s) }
func (s sessionWaitStarted) OnContinuityWaitEnd()   {}

func TestCodexSessionLimitCancelAndBudget(t *testing.T) {
	hint := 15 * time.Second
	manager, executor := issue7017Setup(t, 2, 20*time.Second, nil, "session-limit")
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, RebindOn: SessionAffinityRebindOnQuotaOnly})
	t.Cleanup(selector.Stop)
	manager.SetSelector(selector)
	execute := func(ctx context.Context, session string) error {
		_, err := manager.Execute(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: "gpt-6.1-sol"}, cliproxyexecutor.Options{Headers: http.Header{"Session-Id": {session}}})
		return err
	}
	if err := execute(t.Context(), "other"); err != nil {
		t.Fatal(err)
	}
	executor.err = issue7017HintError{msg: issue7017TurnBody(), hint: &hint}
	started := make(sessionWaitStarted)
	ctx, cancel := context.WithCancel(cliproxyexecutor.WithContinuityWaitObserver(t.Context(), started))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- execute(ctx, "limited") }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("request ended before waiting: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("missing wait notification")
	}
	executor.err = nil
	if err := execute(t.Context(), "other"); err != nil {
		t.Fatalf("unrelated session blocked during wait: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("cancelled wait returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled wait stayed open")
	}
	if calls := executor.callIDs(); len(calls) != 3 {
		t.Fatalf("unexpected replay after cancellation: %v", calls)
	}

	clock := newFakeContinuityClock(time.Now())
	manager.SetContinuityClockForTest(clock)
	manager.SetRetryConfig(2, time.Second, 0)
	before := clock.Now()
	if err := execute(t.Context(), "new"); statusCodeFromError(err) != 429 || SafeResponseHeaders(err).Get("Retry-After") == "" || len(executor.callIDs()) != 3 || clock.Now().Sub(before) != time.Second {
		t.Fatalf("new session bypassed admission or lost Retry-After: %v, calls=%v", err, executor.callIDs())
	}
	manager.SetRetryConfig(2, 20*time.Second, 0)
	clock.Advance(hint)
	executor.err = issue7017HintError{msg: issue7017TurnBody(), hint: &hint}
	start := clock.Now()
	err := execute(t.Context(), "repeated")
	if statusCodeFromError(err) != 429 || clock.Now().Sub(start) != hint || len(executor.callIDs()) != 5 {
		t.Fatalf("expected two attempts within cumulative wait budget, got %v after %v, calls %v", err, clock.Now().Sub(start), executor.callIDs())
	}
	start = clock.Now()
	err = execute(t.Context(), "fresh")
	if statusCodeFromError(err) != 429 || clock.Now().Sub(start) != hint || len(executor.callIDs()) != 6 {
		t.Fatalf("admission and upstream retries must share the budget: %v after %v, calls %v", err, clock.Now().Sub(start), executor.callIDs())
	}
}

func TestCodexAdmissionWaitsForFirstReopenedAccount(t *testing.T) {
	manager, executor := issue7017Setup(t, 0, 0, nil, "admission-a", "admission-b")
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, RebindOn: SessionAffinityRebindOnQuotaOnly})
	t.Cleanup(selector.Stop)
	manager.SetSelector(selector)
	clock := newFakeContinuityClock(time.Now())
	manager.SetContinuityClockForTest(clock)
	run := func(session, model string, limit time.Duration) string {
		t.Helper()
		executor.err = nil
		if limit > 0 {
			executor.err = issue7017HintError{msg: issue7017TurnBody(), hint: &limit}
		}
		n := len(executor.callIDs())
		_, err := manager.Execute(t.Context(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Headers: http.Header{"Session-Id": {session}}})
		calls := executor.callIDs()
		if len(calls) != n+1 || (limit > 0 && statusCodeFromError(err) != 429) || (limit == 0 && err != nil) {
			t.Fatalf("%s: attempts %v, err=%v", session, calls[n:], err)
		}
		return calls[n]
	}
	const model = "gpt-6.1-sol"
	a := run("one", model, 0)
	b := run("two", model, 0)
	if a == b || run("three", model, 0) != a {
		t.Fatal("expected two sessions on the same account and one on the other")
	}
	run("one", model, 25*time.Second)
	run("three", model, 5*time.Second)
	run("two", model, 15*time.Second)
	run("another-model", "gpt-6-astra", 0)
	manager.SetRetryConfig(0, 30*time.Second, 0)
	start := clock.Now()
	if got := run("fresh", model, 0); got != b || clock.Now().Sub(start) != 15*time.Second {
		t.Fatalf("picked %s after %v, want %s after 15s", got, clock.Now().Sub(start), b)
	}
	if got := run("three", model, 0); got != a {
		t.Fatalf("expired sibling moved to %s", got)
	}
	if got := run("another-new", model, 0); got != b {
		t.Fatalf("sibling success prematurely reopened %s", got)
	}
}

func TestIssue7017ExecuteSingleCredentialTerminalRetryAfter(t *testing.T) {
	hint := 256 * time.Second
	manager, executor := issue7017Setup(t, 0, 0, issue7017HintError{msg: issue7017TurnBody(), hint: &hint}, "turn-single")

	_, errExecute := manager.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: "gpt-6.1-sol"}, cliproxyexecutor.Options{})
	if errExecute == nil {
		t.Fatal("expected terminal 429")
	}
	if got := SafeResponseHeaders(errExecute).Get("Retry-After"); got != "256" {
		t.Fatalf("terminal Retry-After = %q, want 256 (err=%v)", got, errExecute)
	}
	if calls := executor.callIDs(); len(calls) != 1 {
		t.Fatalf("calls = %v, want exactly one upstream attempt", calls)
	}
	got, _ := manager.GetByID("turn-single")
	state := got.ModelStates["gpt-6.1-sol"]
	if state == nil || state.Quota.Exceeded || state.Quota.Reason == "quota" {
		t.Fatalf("model state must cool without quota, got %+v", state)
	}

	// A follow-up request inside the deadline advertises the locally computed
	// remaining time, not the stale raw upstream header value.
	_, errFollowUp := manager.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: "gpt-6.1-sol"}, cliproxyexecutor.Options{})
	if errFollowUp == nil {
		t.Fatal("expected follow-up rejection while cooling")
	}
	if gotRetry := SafeResponseHeaders(errFollowUp).Get("Retry-After"); gotRetry == "" {
		t.Fatalf("follow-up must carry a trusted Retry-After (err=%v)", errFollowUp)
	}
	if calls := executor.callIDs(); len(calls) != 1 {
		t.Fatalf("cooling follow-up must not reach upstream, calls=%v", calls)
	}
}

func TestIssue7017ExecuteStreamMultiCredentialFailsOver(t *testing.T) {
	hint := 256 * time.Second
	manager, executor := issue7017Setup(t, 0, 0, issue7017HintError{msg: issue7017TurnBody(), hint: &hint}, "turn-a", "turn-b")

	_, errStream := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: "gpt-6.1-sol"}, cliproxyexecutor.Options{Stream: true})
	if errStream == nil {
		t.Fatal("expected terminal error after both credentials reject")
	}
	calls := executor.callIDs()
	if len(calls) != 2 || calls[0] == calls[1] {
		t.Fatalf("stream must fail over to the second credential, calls=%v", calls)
	}
	if got := SafeResponseHeaders(errStream).Get("Retry-After"); got != "256" {
		t.Fatalf("stream terminal Retry-After = %q, want 256 (err=%v)", got, errStream)
	}
	for _, id := range []string{"turn-a", "turn-b"} {
		got, _ := manager.GetByID(id)
		state := got.ModelStates["gpt-6.1-sol"]
		if state == nil || state.Quota.Exceeded || state.Quota.Reason == "quota" {
			t.Fatalf("%s model state must not be quota: %+v", id, state)
		}
		if sibling := got.ModelStates["gpt-6-astra"]; sibling != nil && (sibling.Unavailable || sibling.Quota.Exceeded) {
			t.Fatalf("%s sibling model must stay available: %+v", id, sibling)
		}
	}
}

func TestIssue7017ExecuteCountCoolsWithoutQuota(t *testing.T) {
	hint := 60 * time.Second
	manager, _ := issue7017Setup(t, 0, 0, issue7017HintError{msg: issue7017TurnBody(), hint: &hint}, "turn-count")

	_, errCount := manager.ExecuteCount(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: "gpt-6.1-sol"}, cliproxyexecutor.Options{})
	if errCount == nil {
		t.Fatal("expected terminal 429")
	}
	if got := SafeResponseHeaders(errCount).Get("Retry-After"); got != "60" {
		t.Fatalf("count terminal Retry-After = %q, want 60 (err=%v)", got, errCount)
	}
	got, _ := manager.GetByID("turn-count")
	state := got.ModelStates["gpt-6.1-sol"]
	if state == nil || state.Quota.Exceeded || state.Quota.Reason == "quota" {
		t.Fatalf("count model state must not be quota: %+v", state)
	}
}

func TestIssue7017CredentialScopedTransientFallsBackToQuota(t *testing.T) {
	hint := 60 * time.Second
	manager := NewManager(nil, nil, nil)
	withQuotaCooldownEnabled(t)
	auth := &Auth{ID: "turn-scoped", Provider: "codex", Metadata: map[string]any{"type": "codex"}}
	issue7017Register(t, manager, auth)

	resultErr := resultErrorFromError(issue7017HintError{msg: issue7017TurnBody(), hint: &hint, scope: true})
	if resultErr.Code == ErrorCodeTransientRateLimit {
		t.Fatal("credential-scoped errors must not downgrade to transient rate limit")
	}
	manager.MarkResult(context.Background(), Result{
		AuthID:          auth.ID,
		Provider:        "codex",
		Model:           "gpt-6.1-sol",
		Success:         false,
		RetryAfter:      &hint,
		CredentialScope: true,
		Error:           resultErr,
	})
	got, _ := manager.GetByID(auth.ID)
	if !got.Quota.Exceeded || got.Quota.Reason != "credential_quota" {
		t.Fatalf("credential-scoped quota must still apply, got %+v", got.Quota)
	}
}

func TestIssue7017TransientZeroCooldownKeepsQuotaDeadline(t *testing.T) {
	withQuotaCooldownEnabled(t)
	prev := transientErrorCooldownSeconds.Load()
	transientErrorCooldownSeconds.Store(-1)
	t.Cleanup(func() { transientErrorCooldownSeconds.Store(prev) })

	future := time.Now().Add(2 * time.Hour)
	manager := NewManager(nil, nil, nil)
	auth := &Auth{
		ID:       "turn-zero-cooldown",
		Provider: "codex",
		Metadata: map[string]any{"type": "codex"},
		ModelStates: map[string]*ModelState{
			"gpt-6.1-sol": {
				Status:         StatusError,
				Unavailable:    true,
				NextRetryAfter: future,
				Quota:          QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: future, BackoffLevel: 2},
			},
		},
	}
	issue7017Register(t, manager, auth)

	manager.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "gpt-6.1-sol",
		Success:  false,
		Error: &Error{
			Code:       ErrorCodeTransientRateLimit,
			Message:    issue7017TurnBody(),
			Retryable:  true,
			HTTPStatus: http.StatusTooManyRequests,
		},
	})

	got, _ := manager.GetByID(auth.ID)
	state := got.ModelStates["gpt-6.1-sol"]
	if state == nil {
		t.Fatal("expected model state")
	}
	if !state.Quota.Exceeded || !state.Quota.NextRecoverAt.Equal(future) || state.Quota.BackoffLevel != 2 {
		t.Fatalf("live quota deadline must survive a zero transient cooldown: %+v", state.Quota)
	}
	if !state.NextRetryAfter.Equal(future) || !state.Unavailable {
		t.Fatalf("model must stay blocked until the quota deadline: next=%v unavailable=%t", state.NextRetryAfter, state.Unavailable)
	}
}
