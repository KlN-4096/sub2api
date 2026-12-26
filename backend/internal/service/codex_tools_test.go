package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/stretchr/testify/require"
)

type toolTokenCache struct {
	OpenAITokenCache
	token string
}

func (c toolTokenCache) GetAccessToken(context.Context, string) (string, error) {
	return c.token, nil
}

type toolAccountRepo struct {
	AccountRepository
	current *Account
}

func (r toolAccountRepo) GetByID(context.Context, int64) (*Account, error) {
	return r.current, nil
}

func TestCodexToolOpaqueRefreshBindsToFreshAccount(t *testing.T) {
	group := &Group{ID: 6, Platform: PlatformOpenAI, Status: StatusActive}
	k := &APIKey{ID: 1, GroupID: &group.ID, Group: group, UserID: 3, User: &User{ID: 3, Status: StatusActive}, Status: StatusActive}
	row := func(member, token string) *Account {
		return &Account{ID: 2, GroupIDs: []int64{6}, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Schedulable: true,
			Status: StatusActive, Credentials: map[string]any{"chatgpt_account_id": "acct", "chatgpt_user_id": member, "access_token": token}}
	}
	s := &OpenAIGatewayService{openAITokenProvider: NewOpenAITokenProvider(nil, toolTokenCache{token: "opaque-new"}, nil)}
	initial := row("member", "opaque-old")
	tools := CodexTools{gateway: s, account: initial, key: k,
		grant: CodexToolGrant{KeyID: 1, AccountID: 2, UserID: 3, GroupID: 6, MemberHash: s.toolMember(k, initial), Revision: "test", Tools: []string{"sites_get_site"}}}
	require.NotEmpty(t, tools.grant.MemberHash)
	for _, invalid := range []*Account{nil, initial, row("different", "opaque-new"), row("", "opaque-new")} {
		s.accountRepo = toolAccountRepo{current: invalid}
		_, err := tools.remote(t.Context())
		require.ErrorIs(t, err, ErrCodexToolDenied)
	}
	fresh := row("member", "opaque-new")
	s.accountRepo = toolAccountRepo{current: fresh}
	remote, err := tools.remote(t.Context())
	require.NoError(t, err)
	require.Equal(t, "opaque-new", remote.Token)
	fresh.ProxyID = &group.ID
	_, err = tools.remote(t.Context())
	require.ErrorIs(t, err, ErrCodexToolUnavailable, "do not fall back to direct egress")
}

func TestCodexToolChangedAnnotations(t *testing.T) {
	p := codexToolPolicies["sites_get_site"]
	tool := openaivideo.AppTool{Name: "sites.get_site", Properties: map[string]bool{"project_id": true}}
	require.True(t, p.available(tool))
	tool.Destructive = true
	require.False(t, p.available(tool))
	tool.Destructive = false
	read := false
	tool.ReadOnly = &read
	require.False(t, p.available(tool))
	require.True(t, *codexToolPolicies["chatgpt_space_patch_page"].tool.Annotations.DestructiveHint)
}

func TestCodexToolResultProvenance(t *testing.T) {
	for _, tc := range []struct{ name, input, raw string }{
		{"sites_create_site", `{"slug":"demo"}`, `{"isError":true,"structuredContent":{"id":"site-1","slug":"demo"}}`},
		{"sites_create_site", `{"slug":"demo"}`, `{"content":[{"type":"text","text":"{\"id\":\"site-1\",\"slug\":\"demo\"}"}]}`},
		{"sites_create_site", `{"slug":"demo"}`, `{"structuredContent":{"id":"site-1","slug":"something-else"}}`},
		{"sites_get_site", `{"project_id":"site-1"}`, `{"structuredContent":{"id":"site-2","title":"PRIVATE"}}`},
		{"chatgpt_space_create_space", `{}`, `{"structuredContent":{"error":{"message":"PRIVATE"},"id":"space-1"}}`},
		{"chatgpt_space_create_page", `{}`, `{"structuredContent":{"metadata":{"page_id":"a"},"content":{"page_id":"b"}}}`},
		{"chatgpt_space_create_page", `{"space_id":"a"}`, `{"structuredContent":{"metadata":{"page_id":"x","drive_space_id":"b"}}}`},
		{"chatgpt_space_read_page", `{"page_id":"x"}`, `{"structuredContent":{"metadata":{"page_id":"y"},"content":{"page_id":"y"}}}`},
		{"sound_create_voice", `{}`, `{"content":[{"type":"text","text":"voice_id: guessed"}]}`},
		{"sound_generate_audio", `{}`, `{"structuredContent":{"task_id":"../../unknown"}}`},
		{"sound_generate_audio", `{}`, `{"structuredContent":{"task_id":"task-1","status":"failed"}}`},
		{"sound_generate_audio", `{}`, `{"structuredContent":{"task_id":"task-1","status":"pending","success":false}}`},
		{"sites_create_site", `{"slug":"demo"}`, `{"structuredContent":{"id":"site-1","slug":"demo","status":"error"}}`},
		{"chatgpt_space_create_space", `{}`, `{"structuredContent":{"id":"space-1","id":"space-2"}}`},
		{"chatgpt_space_create_space", `{}`, `{"structuredContent":{"id":"space-1"},"structuredContent":{"id":"space-2"}}`},
		{"sound_get_audio_result", `{"task_id":"a"}`, `{"structuredContent":{"task_id":"b","url":"PRIVATE"}}`},
	} {
		var args toolObject
		require.NoError(t, json.Unmarshal([]byte(tc.input), &args))
		out, resource := codexToolPolicies[tc.name].project(args, []byte(tc.raw), nil, nil)
		require.Nil(t, resource, tc.name)
		require.True(t, out == nil || out.IsError, tc.name)
	}
}

func TestCodexToolPrivateFieldsNotProjected(t *testing.T) {
	for _, tc := range []struct{ name, input, raw, public, kind string }{
		{"chatgpt_space_create_space", `{}`, `{"structuredContent":{"id":"space-1","name":"Test","root_page_id":"PRIVATE","project_id":"PRIVATE"}}`, "space-1", "space"},
		{"chatgpt_space_read_page", `{"page_id":"page-1"}`, `{"structuredContent":{"metadata":{"page_id":"page-1","url":"PRIVATE"},"content":{"page_id":"page-1","blocks":[{"id":"b","markdown":"say hello","last_modified":"PRIVATE"}]},"references":[{"reference":"PRIVATE"}]}}`, "say hello", ""},
		{"sound_create_voice", `{}`, `{"structuredContent":{"voice_id":"voice-1","owner":"PRIVATE"}}`, "voice-1", "voice"},
		{"sound_generate_audio", `{}`, `{"structuredContent":{"task_id":"task-1","url":"PRIVATE"},"content":[{"type":"audio","data":"YWJj","mimeType":"audio/wav","_meta":{"credential":"PRIVATE"}}]}`, "audio/wav", "audio_task"},
		{"sound_get_audio_result", `{"task_id":"t"}`, `{"content":[{"type":"audio","data":"YWJj","mimeType":"audio/wav"},{"type":"resource_link","uri":"PRIVATE"}]}`, "audio/wav", ""},
	} {
		var args toolObject
		require.NoError(t, json.Unmarshal([]byte(tc.input), &args))
		out, resource := codexToolPolicies[tc.name].project(args, []byte(tc.raw), nil, nil)
		require.NotNil(t, out, tc.name)
		if tc.kind != "" {
			require.NotNil(t, resource)
			require.Equal(t, tc.kind, resource.Kind)
		} else {
			require.Nil(t, resource)
		}
		raw, err := json.Marshal(out)
		require.NoError(t, err)
		require.Contains(t, string(raw), tc.public)
		require.NotContains(t, string(raw), "PRIVATE")
	}
}

func TestCodexToolVideoControlData(t *testing.T) {
	args := toolObject{"modalities": []any{"audio"}}
	for _, raw := range []string{
		`{"structuredContent":{"next_cursor":"one"},"content":[{"type":"text","text":"{\"next_cursor\":\"two\"}"}]}`,
		`{"content":[{"type":"text","text":"{\"next_cursor\":\"one\",\"next_cursor\":\"two\"}"}]}`,
		`{"structuredContent":{"duration_seconds":1,"next_cursor":{"secret":"value"}}}`,
	} {
		out, _ := codexToolPolicies[videoViewTool].project(args, []byte(raw), &codexVideoPage{save: func(openaivideo.AppPageState) string {
			t.Fatal("unverified cursor was stored")
			return ""
		}}, nil)
		require.Nil(t, out)
	}
	raw := `{"structuredContent":{"duration_seconds":3,"next_cursor":"private","frame_count":2},"content":[{"type":"text","text":"{}"},{"type":"text","text":"{\"next_cursor\":\"caption\"}"}]}`
	out, _ := codexToolPolicies[videoViewTool].project(args, []byte(raw), &codexVideoPage{save: func(value openaivideo.AppPageState) string {
		require.Equal(t, "private", value.Cursor)
		return "opaque"
	}}, nil)
	require.NotNil(t, out)
	data, ok := out.StructuredContent.(toolObject)
	require.True(t, ok)
	require.Equal(t, "pending", data["audio_status"])
	require.Equal(t, 0, data["frame_count"])
	require.Equal(t, "opaque", data["next_cursor"])
}

func TestCodexToolVideoKeepsOnlyVerifiedTiming(t *testing.T) {
	page := &codexVideoPage{}
	page.frameLabel("Frame at 0.1234s:")
	page.frameLabel("Frame at 0.5s: PRIVATE")
	page.frameLabel("Frame at 1.75 seconds")
	require.Equal(t, []any{0.1234, nil, 1.75}, page.stamps)
	wav := []byte("silence")
	require.False(t, page.duplicateAudio("Audio [0.00s, 1.0s)", "audio/wav", wav))
	next := &codexVideoPage{state: page.state}
	require.True(t, next.duplicateAudio("Audio [0s, 1s]", "audio/wav", wav))
	require.False(t, next.duplicateAudio("Audio [1s, 2s)", "audio/wav", wav))
	require.False(t, next.duplicateAudio("Audio [0s, 1s)", "audio/wav", []byte("different")))
	require.False(t, next.duplicateAudio("", "audio/wav", wav))
	require.False(t, next.duplicateAudio("Audio [0s, 1s) PRIVATE", "audio/wav", wav))
	require.Equal(t, []any{[2]float64{1, 2}, [2]float64{0, 1}, nil, nil}, next.ranges)
	require.Equal(t, 1, next.omitted)
	require.False(t, (&codexVideoPage{}).duplicateAudio("Audio [0s, 1s)", "audio/wav", wav))
}

func TestCodexToolPolicyClosed(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"chatgpt_space_create_page", `{"title":"Demo","parent_page_id":"foreign"}`},
		{"chatgpt_space_create_page", `{"title":"Demo","initial_blocks":["![image](library-file:foreign)"]}`},
		{"chatgpt_space_patch_page", `{"page_id":"x","changes":[{"block_id":"b","expected_hash":"v","replacements":[{"old":"a","new":"z","file_id":"foreign"}]}]}`},
		{"sites_get_site", `{"project_id":"a","include_mcp_connection":true}`},
		{"sound_generate_audio", `{"caption":{"description":"test"},"seconds":2,"retry_task_id":"foreign"}`},
		{"sound_get_audio_result", `{"task_id":"t","part":3}`},
		{"sound_get_audio_result", `{"task_id":"t","part":0.5}`},
		{"sound_get_audio_result", `{"task_id":"t","url":"https://example.org"}`},
		{"sound_extend_audio", `{"caption":{"description":"test"},"seconds":2,"voice_id":"a","source_state":"foreign"}`},
		{videoViewTool, `{"file_id":"a","cursor":"foreign"}`},
		{videoViewTool, `{"file_id":"a","modalities":["audio","audio"]}`},
		{videoViewTool, `{"file_id":"a","start":2,"end":1}`},
	} {
		var args toolObject
		require.NoError(t, json.Unmarshal([]byte(tc.body), &args))
		p := codexToolPolicies[tc.name]
		require.True(t, p.validator.Validate(args) != nil || !validToolArgs(p, args), tc.body)
	}
}
