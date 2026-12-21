package upstreamrecord

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func rollingOptions(t *testing.T) Options {
	t.Helper()
	root := t.TempDir()
	return Options{Directory: filepath.Join(root, "records"), KeyFile: filepath.Join(root, "key"), MaxBytes: 2 << 20, ErrorMaxBytes: 4 << 20}
}

func poolFiles(t *testing.T, opts Options, kind string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(opts.Directory, "*."+kind+archiveSuffix))
	require.NoError(t, err)
	return files
}

func readCapture(t *testing.T, opts Options, name string) (Summary, []Event) {
	t.Helper()
	key, err := os.ReadFile(opts.KeyFile)
	require.NoError(t, err)
	plain, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NotContains(t, string(plain), "private-prompt")
	var events []Event
	require.NoError(t, ReadArchive(bytes.NewReader(plain), key, func(e Event) error {
		events = append(events, e)
		return nil
	}))
	require.GreaterOrEqual(t, len(events), 2)
	require.Equal(t, "capture_start", events[0].Kind)
	require.Equal(t, "capture_end", events[len(events)-1].Kind)
	var s Summary
	require.NoError(t, json.Unmarshal(events[len(events)-1].Details, &s))
	check := NewIntegrityChecker()
	for _, e := range events {
		_, err = check.Observe(e)
		require.NoError(t, err)
		require.Equal(t, events[0].CaptureID, e.CaptureID)
	}
	total, gaps := check.Counts()
	require.Equal(t, 1, total)
	require.Equal(t, s.RecordingComplete, gaps == 0)
	return s, events
}

func recordHTTP(t *testing.T, r *Recorder, status int, typ string, payload string, readEOF bool) string {
	t.Helper()
	c := r.Begin(1, nil)
	require.NotNil(t, c)
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid/v1/responses", strings.NewReader("private-prompt"))
	require.NoError(t, err)
	resp, err := HTTP(c, req, func(req *http.Request) (*http.Response, error) {
		_, err = io.Copy(io.Discard, req.Body)
		require.NoError(t, err)
		require.NoError(t, req.Body.Close())
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {typ}},
			Body: io.NopCloser(strings.NewReader(payload))}, nil
	})
	require.NoError(t, err)
	var got bytes.Buffer
	if readEOF {
		// Exercise the recorder at arbitrary boundaries without consuming the
		// whole stream at once, including a CR/LF split.
		_, err = io.CopyBuffer(struct{ io.Writer }{&got}, resp.Body, make([]byte, 9))
	} else {
		_, err = io.CopyN(&got, resp.Body, int64(len(payload)))
	}
	require.NoError(t, err)
	require.Equal(t, payload, got.String())
	require.NoError(t, resp.Body.Close())
	return c.ID()
}

func TestRecorderRollingOutcomes(t *testing.T) {
	const done = "data: {\"type\":\"response.completed\",\"response\":{\"error\":null}}\r\n\r\n"
	const first = "data: {\"type\":\"response.created\"}\n\n"
	const sse = "text/event-stream; charset=utf-8"
	const api = "application/json"
	for _, tc := range []struct {
		name                    string
		status                  int
		media, payload, failure string
		noEOF                   bool
	}{
		{"bad-request", 400, api, "Bad Request", "http_error", false},
		{"rate-limit", 429, api, "too many", "http_error", false},
		{"server-error", 502, "text/html", "gateway error", "http_error", false},
		{"json-error", 200, api, `{"error":{"message":"failed"}}`, "response_error", false},
		{"sse-failed", 200, sse, first + "data: {\"type\":\"response.failed\"}\n\n", "response.failed", false},
		{"sse-no-content-type", 200, "", first + "data: {\"type\":\"error\"}", "error", true},
		{"sse-event", 200, sse, first + "event: error\r\ndata: {\"message\":\"test\"}\r\n", "error", true},
		{"sse-no-end", 200, sse, first + "data: [DONE]\n\n", "missing_terminal", false},
		{"sse-empty", 200, sse, "", "missing_terminal", false},
		{"sse-incomplete", 200, sse, first + "data: {\"type\":\"response.incomplete\"}\n", "response.incomplete", true},
		{"sse-bridge-close", 200, sse, first + done, "", true},
		{"sse-final-line", 200, sse, strings.TrimSpace(done), "", true},
		{"sse-event-only-type", 200, sse, "event: response.completed\ndata: {\"response\":{}}\n", "", true},
		{"quoting-error", 200, sse, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"response.failed\"}\n\n" + done, "", false},
		{"json-success", 200, api, `{"output":"error","status":"completed","error":null}`, "", false},
		{"body-not-consumed", 200, api, "partial", "early_close", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := rollingOptions(t)
			r := New(opts)
			id := recordHTTP(t, r, tc.status, tc.media, tc.payload, !tc.noEOF)
			closeRecording(t, r)
			kind := "normal"
			if tc.failure != "" {
				kind = "error"
			}
			files := poolFiles(t, opts, kind)
			require.Len(t, files, 1)
			require.Contains(t, files[0], id)
			s, events := readCapture(t, opts, files[0])
			require.True(t, s.RecordingComplete)
			require.Equal(t, tc.status, s.HTTPStatus)
			require.Equal(t, tc.failure, s.Failure)
			var request, response []byte
			for _, e := range events {
				switch e.Kind {
				case "request_body":
					request = append(request, e.Data...)
				case "response_body":
					response = append(response, e.Data...)
				}
			}
			require.Equal(t, "private-prompt", string(request))
			require.Equal(t, tc.payload, string(response))
		})
	}
}

func TestRecorderRollingIndependentWholeCapturesAndRestart(t *testing.T) {
	opts := rollingOptions(t)
	opts.MaxBytes, opts.ErrorMaxBytes = 1, 1 // A single capture may exceed its target.
	require.NoError(t, os.Mkdir(opts.Directory, 0700))
	require.NoError(t, os.WriteFile(opts.KeyFile, bytes.Repeat([]byte{1}, keyBytes), 0600))
	legacy := filepath.Join(opts.Directory, "20261030T030641.146011008-2177ce0e52c52b6b.oaicapture")
	require.NoError(t, os.WriteFile(legacy, []byte("old mixed segment"), 0600))
	for _, cycle := range []int{1, 2} {
		r := New(opts)
		// An unresolved request cannot be evicted by normal traffic.
		slow := r.Begin(11, nil)
		slow.Data("request_body", []byte("private-prompt"))
		errID := recordHTTP(t, r, 400, "text/plain", "bad", true)
		expect := func(kind, id string) {
			t.Helper()
			require.Eventually(t, func() bool {
				files, _ := filepath.Glob(filepath.Join(opts.Directory, "*."+kind+archiveSuffix))
				return len(files) == 1 && strings.Contains(files[0], id)
			}, 3*time.Second, 5*time.Millisecond)
		}
		expect("error", errID)
		var latest string
		for i := 0; i < 3; i++ {
			latest = recordHTTP(t, r, 200, "application/json", `{}`, true)
			expect("normal", latest)
		}
		expect("error", errID)
		slow.MarkFailure("transport_error")
		slow.Finish("transport_error")
		closeRecording(t, r)
		expect("normal", latest)
		expect("error", slow.ID())
		for _, kind := range []string{"normal", "error"} {
			s, _ := readCapture(t, opts, poolFiles(t, opts, kind)[0])
			require.True(t, s.RecordingComplete)
		}
		require.False(t, r.failed.Load(), "cycle %d", cycle)
	}
	content, err := os.ReadFile(legacy)
	require.NoError(t, err)
	require.Equal(t, "old mixed segment", string(content))
}

func TestRecorderRollingQueueLossStillReportsError(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	r.once.Do(func() {})
	c := r.Begin(1, nil)
	for i := 0; i <= queueEntries; i++ {
		c.Data("request_body", []byte("x"))
	}
	c.observeHeaders(&http.Request{}, &http.Response{StatusCode: 400})
	c.Data("response_body", bytes.Repeat([]byte("private-prompt"), 1000))
	c.Finish("eof")
	go r.run()
	closeRecording(t, r)
	files := poolFiles(t, opts, "error")
	require.Len(t, files, 1)
	s, _ := readCapture(t, opts, files[0])
	require.False(t, s.RecordingComplete)
	require.Positive(t, s.LostEvents)
	require.Equal(t, 400, s.HTTPStatus)
	require.Len(t, s.ErrorPreview, previewBytes)
	require.True(t, bytes.HasPrefix(s.ErrorPreview, []byte("private-prompt")))
}

func TestRecorderRollingBurstPreservesReconnectAndTerminal(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	// Model a full-history replay and a second turn overlapping the writer.
	// No reader drains the queue while the two client frames are submitted.
	r.once.Do(func() {})
	payload := bytes.Repeat([]byte("x"), 22_543_798)
	for i := range 2 {
		c := r.Begin(1, nil)
		c.StartWSTurn()
		c.DataEvent("ws_send", payload, map[string]int{"frame": i})
		frame := []byte(`{"type":"response.completed"}`)
		c.ObserveWS(frame)
		c.DataEvent("ws_receive", frame, map[string]int{"frame": i})
		c.Finish("ws_terminal")
	}
	payload[0] = 'y'
	go r.run()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, r.Close(ctx))
	require.Zero(t, r.queuedBytes.Load())
	files := poolFiles(t, opts, "normal")
	require.Len(t, files, 2)
	for _, file := range files {
		s, events := readCapture(t, opts, file)
		require.True(t, s.RecordingComplete, "a single large frame must not lose the reply")
		var sent int
		for _, e := range events {
			if e.Kind == "ws_send" {
				require.Equal(t, byte('x'), e.Data[0])
				sent += len(e.Data)
			}
		}
		require.Equal(t, len(payload), sent)
		require.Equal(t, "ws_receive", events[len(events)-2].Kind)
	}
}

func TestRecorderRollingOversizedInputRetainsFailureEvidence(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	r.once.Do(func() {})
	c := r.Begin(1, nil)
	// Simulate other captures occupying the entire input allowance while
	// the writer is paused. Only the reserved reply space remains.
	const occupied = queueBytes - replyReserveBytes
	r.queuedBytes.Store(occupied)
	c.Data("request_body", make([]byte, chunkBytes))
	c.observeHeaders(&http.Request{}, &http.Response{StatusCode: 400})
	c.Data("response_body", []byte(`{"error":"synthetic"}`))
	c.Finish("eof")
	r.queuedBytes.Add(-occupied)
	go r.run()
	closeRecording(t, r)
	files := poolFiles(t, opts, "error")
	require.Len(t, files, 1)
	s, events := readCapture(t, opts, files[0])
	require.False(t, s.RecordingComplete)
	require.Positive(t, s.LostEvents)
	require.Equal(t, int64(chunkBytes), s.ObservedBytes["request_body"])
	require.Equal(t, "response_body", events[len(events)-2].Kind)
	require.Zero(t, r.queuedBytes.Load())
}

func TestRecorderRollingHeaderDeadlineIsNotClientCancellation(t *testing.T) {
	for _, cause := range []error{ErrFirstOutputTimeout, context.Canceled} {
		opts := rollingOptions(t)
		r := New(opts)
		ctx, cancel := context.WithCancelCause(t.Context())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.invalid/responses", nil)
		require.NoError(t, err)
		_, err = HTTP(r.Begin(1, nil), req, func(*http.Request) (*http.Response, error) {
			cancel(cause)
			return nil, context.Canceled
		})
		require.ErrorIs(t, err, context.Canceled)
		closeRecording(t, r)
		if cause == ErrFirstOutputTimeout {
			files := poolFiles(t, opts, "error")
			require.Len(t, files, 1)
			s, _ := readCapture(t, opts, files[0])
			require.Equal(t, "first_output_timeout", s.Failure)
		} else {
			require.Empty(t, poolFiles(t, opts, "error"))
			require.Len(t, poolFiles(t, opts, "normal"), 1)
		}
	}
}

func TestRecorderRollingTransportAndReadErrors(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	req, err := http.NewRequest(http.MethodGet, "https://example.invalid/responses", nil)
	require.NoError(t, err)
	_, err = HTTP(r.Begin(1, nil), req, func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	body, writer := io.Pipe()
	require.NoError(t, writer.CloseWithError(io.ErrUnexpectedEOF))
	resp, err := HTTP(r.Begin(1, nil), req, func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: body}, nil
	})
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, resp.Body.Close())
	closeRecording(t, r)
	require.Len(t, poolFiles(t, opts, "error"), 2)
	require.Empty(t, poolFiles(t, opts, "normal"))
}

func TestRecorderRollingCrashRecoveryAndKey(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	c := r.Begin(1, nil)
	c.Finish("eof")
	closeRecording(t, r)
	files := poolFiles(t, opts, "normal")
	require.Len(t, files, 1)
	pending := strings.TrimSuffix(files[0], ".normal"+archiveSuffix) + ".pending"
	require.NoError(t, os.Rename(files[0], pending))
	missing := opts
	missing.KeyFile += ".missing"
	_, err := openArchive(missing)
	require.True(t, errors.Is(err, os.ErrNotExist))
	require.FileExists(t, pending)
	r = New(opts)
	r.Begin(1, nil).Finish("eof")
	closeRecording(t, r)
	require.NoFileExists(t, pending)
	require.Len(t, poolFiles(t, opts, "error"), 1)
	require.Len(t, poolFiles(t, opts, "normal"), 1)
}

func TestRecorderRollingHugeLineDoesNotHideFollowingFailure(t *testing.T) {
	o := outcome{inspect: true, responses: true}
	o.observeBody([]byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"" + strings.Repeat("a", 4<<20)))
	require.LessOrEqual(t, len(o.line), linePrefix)
	o.observeBody([]byte("\"}\n\ndata: {\"type\":\"response.failed\"}\n\n"))
	require.Equal(t, "response.failed", o.failure)
}

func TestRecorderRollingBridgeTerminalAndCanceledTurn(t *testing.T) {
	opts := rollingOptions(t)
	r := New(opts)
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid/responses", nil)
	require.NoError(t, err)
	require.Nil(t, HTTPBodyCapture(nil))
	for _, event := range []string{"response.cancelled", "response.completed", "response.failed"} {
		c := r.Begin(1, nil)
		resp, err := HTTP(c, req, func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader("unread"))}, nil
		})
		require.NoError(t, err)
		require.Same(t, c, HTTPBodyCapture(resp))
		HTTPBodyCapture(resp).ObserveTerminal(event)
		require.NoError(t, resp.Body.Close())
	}
	closeRecording(t, r)
	require.Len(t, poolFiles(t, opts, "normal"), 2)
	require.Len(t, poolFiles(t, opts, "error"), 1)
}
