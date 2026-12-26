package service

import (
	"bytes"
	"crypto/sha256"
	"regexp"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A text label is just a private lookup hint, never a grant. A new receipt
// authorizes ONLY the exact WAV received from this user's successful write.
var soundLocator = regexp.MustCompile(`^audiogen_[0-9a-f]{32}$`)

type codexSoundCall struct {
	receipt *CodexToolResource
	part    int
	fetch   func(openaivideo.SoundLink) (*openaivideo.SoundClip, error)
}

func (s *codexSoundCall) prepareRead(args toolObject, owned *CodexToolResource) bool {
	if s == nil || owned.Kind != "audio_task" || owned.ID != args["task_id"] {
		return false
	}
	if part, ok := args["part"].(float64); ok {
		s.part = int(part)
		delete(args, "part")
	}
	if owned.SoundTaskID == "" && len(owned.SoundSHA256) == 0 {
		return true // Existing structured task grant, including pending tasks.
	}
	if !soundLocator.MatchString(owned.SoundTaskID) || len(owned.SoundSHA256) != sha256.Size {
		return false
	}
	s.receipt = owned
	args["task_id"] = owned.SoundTaskID
	return true
}

func (r *appReply) soundResult(args toolObject, s *codexSoundCall) (*mcp.CallToolResult, *CodexToolResource) {
	if s == nil {
		s = &codexSoundCall{}
	}
	expected, reading := args["task_id"].(string)
	id, _ := r.Data["task_id"].(string)
	if r.Data["task_id"] != nil && (!toolResourceID.MatchString(id) || (reading && id != expected)) {
		return nil, nil
	}
	var wav *openaivideo.SoundLink
	var hint string
	for i := range r.Content {
		block := &r.Content[i]
		switch block.Type {
		case "resource_link":
			if block.MIME == "audio/wav" {
				if wav != nil {
					return nil, nil
				}
				wav = &block.SoundLink
			}
		case "text":
			if value, ok := strings.CutPrefix(block.Text, "Task ID: "); ok {
				if hint != "" || !soundLocator.MatchString(value) {
					return nil, nil
				}
				hint = value
			}
		}
	}
	media := r.media(false, true, nil)
	if wav == nil {
		// Never downgrade a digest-bound receipt to a text/inline result.
		if s.receipt != nil || s.part != 0 || (id == "" && len(media) == 0) {
			return nil, nil
		}
		var created *CodexToolResource
		if !reading && id != "" {
			created = &CodexToolResource{Kind: "audio_task", ID: id}
		}
		result := toolData(toolFields(r.Data, "task_id", "status", "seconds", "retry_after_seconds"))
		result.Content = append(result.Content, media...)
		return result, created
	}
	if len(media) != 0 || r.IsError == nil || s.fetch == nil ||
		(hint != "" && ((reading && hint != expected) || (id != "" && hint != id))) {
		return nil, nil
	}
	clip, err := s.fetch(*wav)
	if err != nil {
		return toolFailure("Cannot retrieve a verified Sound file. Do not automatically retry a write."), nil
	}
	if s.receipt != nil && !bytes.Equal(clip.Digest[:], s.receipt.SoundSHA256) {
		return nil, nil
	}
	var created *CodexToolResource
	switch {
	case s.receipt != nil:
		id = s.receipt.ID
	case reading:
		id = expected
	case hint != "" || soundLocator.MatchString(id):
		if hint == "" {
			hint = id
		}
		id = "snd_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		created = &CodexToolResource{Kind: "audio_task", ID: id, SoundTaskID: hint, SoundSHA256: clip.Digest[:]}
	case id != "":
		created = &CodexToolResource{Kind: "audio_task", ID: id}
	}
	out := toolObject{
		"status": "completed", "seconds": clip.Seconds, "part": s.part,
		"audio_start_seconds": clip.Start, "audio_end_seconds": clip.End,
	}
	if id != "" {
		out["task_id"] = id
		if clip.End < clip.Seconds {
			out["next_part"] = s.part + 1
		}
	} else {
		out["retrievable"] = false
	}
	result := toolData(out)
	result.Content = append(result.Content, &mcp.AudioContent{MIMEType: "audio/wav", Data: clip.WAV})
	return result, created
}
