package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const (
	weeklyQuotaCode      = "quota_exhausted"
	quotaRoutingModelKey = "openai_quota_routing_model"
)

func weeklyQuotaFailure(reset time.Time) responsesFailedError {
	return responsesFailedError{
		Code: weeklyQuotaCode, ResetsAt: reset.Unix(),
		Message: fmt.Sprintf("Weekly quota exhausted. Do not retry before %s.", reset.UTC().Format(time.RFC3339)),
	}
}

func isWeeklyQuotaCandidate(failure *service.UpstreamFailoverError) bool {
	if failure == nil || failure.StatusCode != http.StatusTooManyRequests || failure.RawRelayResponse ||
		failure.RequestScopedTransient || failure.IsOpenAICapacityShed() {
		return false
	}
	for _, path := range []string{"error.type", "error.code", "response.error.type", "response.error.code"} {
		if gjson.GetBytes(failure.ResponseBody, path).Str == "usage_limit_reached" {
			return true
		}
	}
	return false
}

func (h *OpenAIGatewayHandler) confirmedWeeklyReset(ctx context.Context, key *service.APIKey, model string) time.Time {
	if h.gatewayService == nil || model == "" || key == nil || key.GroupID == nil || openAICompatibleRequestPlatform(ctx, key) != service.PlatformOpenAI {
		return time.Time{}
	}
	return h.gatewayService.DiagnoseModelAvailabilityForPlatform(ctx, key.GroupID, model, service.PlatformOpenAI).WeeklyQuotaResetAt
}

// A live upstream 429 is not sufficient: check the whole pool *after*
// normal failover and operator error passthrough rules have run.
func (h *OpenAIGatewayHandler) writeExhaustedWeeklyQuota(c *gin.Context, failure *service.UpstreamFailoverError, streaming bool) bool {
	if !isWeeklyQuotaCandidate(failure) {
		return false
	}
	reset := h.confirmedWeeklyReset(c.Request.Context(), getOpsAPIKey(c), c.GetString(quotaRoutingModelKey))
	if !reset.After(time.Now()) {
		return false
	}
	writeOpenAIWeeklyQuota(c, reset, streaming)
	return true
}

// The switch budget may end without a second scheduler lookup. This also
// covers a later passthrough turn that cannot safely move to another socket.
func (h *OpenAIGatewayHandler) closeWSAfterFailover(c *gin.Context, conn *coderws.Conn, failure *service.UpstreamFailoverError) {
	if isWeeklyQuotaCandidate(failure) {
		reset := h.confirmedWeeklyReset(c.Request.Context(), getOpsAPIKey(c), c.GetString(quotaRoutingModelKey))
		if reset.After(time.Now()) {
			closeOpenAIWeeklyQuota(c, conn, reset)
			return
		}
	}
	closeOpenAIWSFailoverExhausted(c, conn, failure)
}

// Only after selection has failed. Never turn an internal scheduler error,
// a temporary overload or one exhausted account in a mixed pool into a 403.
func (h *OpenAIGatewayHandler) handleTextNoAccount(c *gin.Context, key *service.APIKey, model, displayModel string, selectionErr error, streaming bool) {
	ctx := c.Request.Context()
	platform := openAICompatibleRequestPlatform(ctx, key)
	cls := classifyNoAccountError(ctx, h.gatewayService, key, model, displayModel, platform)
	if cls.ModelNotFound {
		service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalModelConfiguration)
	} else if selectionErr == nil || isOpsNoAvailableAccountError(selectionErr) {
		markOpsRoutingCapacityLimited(c)
		if cls.WeeklyQuotaResetAt.After(time.Now()) && (selectionErr == nil || errors.Is(selectionErr, service.ErrNoAvailableAccounts)) {
			writeOpenAIWeeklyQuota(c, cls.WeeklyQuotaResetAt, streaming)
			return
		}
	}
	cls = classifySelectionFailureError(selectionErr, cls)
	cls.applyRetryAfter(c)
	cls = customizeCompositeNoAccountResponse(c, key, selectionErr, cls)
	if GetInboundEndpoint(c) == EndpointMessages {
		h.anthropicStreamingAwareError(c, cls.Status, cls.ErrType, cls.Message, streaming)
		return
	}
	h.handleStreamingAwareError(c, cls.Status, cls.ErrType, cls.Message, streaming)
}

func writeOpenAIWeeklyQuota(c *gin.Context, reset time.Time, streaming bool) {
	failure := weeklyQuotaFailure(reset)
	streaming = service.StopOpenAICompactSSEKeepaliveCommitted(c) || streaming || c.Writer.Written()
	if streaming {
		service.MarkOpsStreamFailure(c, "permission_error", failure.Code, failure.Message, http.StatusForbidden)
		if inboundIsResponses(c) {
			writeResponsesFailedEvent(c, failure)
			return
		}
	}
	payload := gin.H{"error": gin.H{
		"type": "permission_error", "code": failure.Code,
		"message": failure.Message, "resets_at": failure.ResetsAt,
	}}
	if GetInboundEndpoint(c) == EndpointMessages {
		payload["type"] = "error"
	}
	if streaming {
		c.SSEvent("error", payload)
		c.Writer.Flush()
		return
	}
	c.Writer.Header().Del("Retry-After")
	c.JSON(http.StatusForbidden, payload)
}

// The upgrade has already committed HTTP 101. Send a structured error before
// closing with a non-retryable policy violation instead of "try again later".
func closeOpenAIWeeklyQuota(c *gin.Context, conn *coderws.Conn, reset time.Time) {
	failure := weeklyQuotaFailure(reset)
	markOpsRoutingCapacityLimited(c)
	service.MarkOpsStreamFailure(c, "permission_error", failure.Code, failure.Message, http.StatusForbidden)
	payload, _ := json.Marshal(gin.H{
		"type": "error", "status": http.StatusForbidden,
		"error": gin.H{"type": "permission_error", "code": failure.Code, "message": failure.Message, "resets_at": failure.ResetsAt},
	})
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	if err := conn.Write(ctx, coderws.MessageText, payload); err != nil {
		_ = c.Error(err)
	}
	closeOpenAIClientWS(conn, coderws.StatusPolicyViolation, failure.Code+": "+failure.Message)
}
