package service

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"slices"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
)

// Only numeric timing is public; arbitrary labels can contain file references
// or other private metadata. A missing label occupies a null slot so subsequent
// timestamps stay aligned with their corresponding media blocks.
type codexVideoPage struct {
	state        openaivideo.AppPageState
	save         func(openaivideo.AppPageState) string
	stamps       []any
	ranges       []any
	hasFrameTime bool
	hasAudioTime bool
	omitted      int
}

const videoSeconds = `([0-9]{1,16}(?:\.[0-9]{1,12})?)\s*(?:s|secs?|seconds?|秒)`

var (
	videoFrameTime = regexp.MustCompile(`(?i)^frame\s+at\s+` + videoSeconds + `[:.]?$`)
	videoAudioTime = regexp.MustCompile(`(?i)^audio\s*\[\s*` + videoSeconds + `\s*,\s*` + videoSeconds + `\s*[\])]\.?$`)
)

func (p *codexVideoPage) frameLabel(label string) {
	var stamp any
	if match := videoFrameTime.FindStringSubmatch(label); match != nil {
		stamp, _ = strconv.ParseFloat(match[1], 64)
		p.hasFrameTime = true
	}
	p.stamps = append(p.stamps, stamp)
}

// Some upstream pages repeat the complete soundtrack. Equal PCM at different
// positions (e.g. silence) is NOT a repeat. Without an exact interval do not
// guess, and do not carry a digest or drop audio.
func (p *codexVideoPage) duplicateAudio(label, mime string, data []byte) bool {
	var interval any
	if match := videoAudioTime.FindStringSubmatch(label); match != nil {
		start, _ := strconv.ParseFloat(match[1], 64)
		end, _ := strconv.ParseFloat(match[2], 64)
		if end > start {
			h := sha256.New()
			fmt.Fprintf(h, "%g:%g:%s:", start, end, mime)
			_, _ = h.Write(data) // hash.Hash.Write never returns an error.
			id := [sha256.Size]byte(h.Sum(nil))
			if slices.Contains(p.state.SentAudio, id) {
				p.omitted++
				return true
			}
			if len(p.state.SentAudio) >= openaivideo.MaxAppAudioReceipts {
				p.state.SentAudio = slices.Delete(p.state.SentAudio, 0, 1)
			}
			p.state.SentAudio = append(p.state.SentAudio, id)
			interval = [2]float64{start, end}
			p.hasAudioTime = true
		}
	}
	p.ranges = append(p.ranges, interval)
	return false
}
