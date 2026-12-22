package service

import (
	"context"
	"strings"
	"time"
)

const (
	codexWeeklyWindow        = 7 * 24 * time.Hour
	codexResetClockTolerance = time.Minute
)

// DiagnoseModelAvailabilityForPlatform reports whether the requested model
// is configured to be served by any persistently eligible OpenAI-compatible
// account in the group for the given platform (e.g. PlatformOpenAI,
// PlatformGrok). The platform scopes the candidate pool so distinct
// OpenAI-compatible platforms do not cross-contaminate diagnosis results.
// The query bypasses scheduler snapshots and ignores transient runtime state.
//
// Safe to call on the error path: returns {true,true} on any internal
// failure or when the inputs preclude meaningful diagnosis (empty model,
// nil service), so callers stay on the 503 fallback branch.
func (s *OpenAIGatewayService) DiagnoseModelAvailabilityForPlatform(
	ctx context.Context,
	groupID *int64,
	requestedModel string,
	platform string,
) ModelAvailabilityDiagnosis {
	if s == nil {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}
	if s.accountRepo == nil {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}

	poolActive := openAICompositePoolActive(ctx)
	var platforms []string
	cachePlatform := NormalizeOpenAICompatiblePlatform(platform)
	if poolActive {
		platforms = activeCompositePoolPlatformsForDiagnosis(ctx)
		if len(platforms) == 0 {
			return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
		}
		cachePlatform = "pool:" + strings.Join(platforms, ",")
	} else {
		platforms = []string{cachePlatform}
	}

	queryGroupID := groupID
	includeGrouped := false
	if s.cfg.UsesSharedSimpleModePool() {
		queryGroupID = nil
		includeGrouped = true
	}
	key := modelAvailabilityDiagnosisCacheKey{
		platform:   cachePlatform,
		model:      requestedModel,
		noGroup:    queryGroupID == nil,
		grouped:    includeGrouped,
		contextKey: modelAvailabilityDiagnosisContextKey(ctx),
	}
	if queryGroupID != nil {
		key.groupID = *queryGroupID
	}
	return s.modelAvailabilityDiagCache.getOrLoad(key, func() (ModelAvailabilityDiagnosis, bool) {
		accounts, err := s.accountRepo.ListModelAvailabilityCandidates(
			ctx,
			queryGroupID,
			platforms,
			includeGrouped,
		)
		if err != nil {
			// Conservative fallback so the caller keeps returning 503; we do
			// not want a transient lookup failure to flip into 404
			// model_not_found. Do not cache the failure: the next request
			// retries.
			return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}, false
		}

		diag := ModelAvailabilityDiagnosis{}
		var earliestRecovery time.Duration
		var weeklyReset time.Time
		now := time.Now()
		allWeekly := !poolActive && cachePlatform == PlatformOpenAI
		// A supporting account with no persisted cooldown is waiting on a runtime
		// filter (quota, RPM, window cost, ...) whose recovery time is unknown, so
		// the pool-level hint must be omitted rather than inflated by a cooling peer.
		hasUncooledCandidate := false
		for i := range accounts {
			diag.HasAccountsInPool = true
			upstreamModel := resolveOpenAIAccountUpstreamModelForRequest(&accounts[i], requestedModel, false)
			if isRetiredOpenAISubscriptionModel(&accounts[i], upstreamModel) {
				diag.HasRetiredSubscriptionModel = true
			}
			supported := false
			if poolActive {
				supported = openAISchedulingModelSupported(ctx, &accounts[i], requestedModel, false)
			} else {
				supported = accounts[i].IsModelSupported(requestedModel)
			}
			if supported {
				diag.HasModelSupport = true
				if allWeekly {
					reset, ok := exhaustedCodexWeeklyReset(&accounts[i], upstreamModel, now)
					if !ok {
						allWeekly = false
					} else if weeklyReset.IsZero() || reset.Before(weeklyReset) {
						weeklyReset = reset
					}
				}
				if remaining := accountCooldownRemaining(ctx, &accounts[i], requestedModel); remaining > 0 {
					if earliestRecovery == 0 || remaining < earliestRecovery {
						earliestRecovery = remaining
					}
				} else {
					hasUncooledCandidate = true
				}
			}
		}
		if hasUncooledCandidate {
			earliestRecovery = 0
		}
		if allWeekly && diag.HasModelSupport {
			diag.WeeklyQuotaResetAt = weeklyReset
		}
		diag.RetryAfterSeconds = ceilRetryAfterSeconds(earliestRecovery, DownstreamRetryAfterMaxSeconds(s.cfg))
		return diag, true
	})
}

// Neither a long cooldown nor a weekly reset timestamp by itself proves
// exhaustion. A pending credit reset, a different quota pool or a backup
// without a matching limit must keep the ordinary retryable response.
func exhaustedCodexWeeklyReset(a *Account, model string, now time.Time) (time.Time, bool) {
	if !a.IsOpenAIOAuthLike() || a.UsesGatewayPool() || a.IsShadow() || isCodexSparkModel(model) ||
		ResolveOpenAIAutoResetCreditConfig(a).Enabled || readOpenAIQuotaUsedPercent(a.Extra, "7d") != 100 {
		return time.Time{}, false
	}
	// Normalize labels the longer window "7d" even if its duration differs
	// or is unknown. Require the actual window length before returning 403.
	if parseExtraFloat64(a.Extra["codex_7d_window_minutes"]) != codexWeeklyWindow.Minutes() {
		return time.Time{}, false
	}
	reset, ok := openAICodexWindowResetAt(a.Extra, "7d")
	if !ok || !reset.After(now) || reset.Sub(now) > codexWeeklyWindow {
		return time.Time{}, false
	}
	// Require the scheduler's actual account-wide 429 cooldown, not a
	// concurrency incident, 5h limit, overload or a percentage-only warning.
	// The two persisted timestamps are sampled separately at second precision.
	if a.RateLimitResetAt == nil || !a.RateLimitResetAt.After(now) || a.RateLimitResetAt.Sub(reset).Abs() > codexResetClockTolerance {
		return time.Time{}, false
	}
	return reset.UTC(), true
}
