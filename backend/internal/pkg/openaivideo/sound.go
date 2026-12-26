package openaivideo

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

// Sound returns canonical PCM16 WAVs. One minute at 48 kHz stereo fits the
// 16 MiB base64 budget. Hash the entire original but retain just one part.
const (
	soundPartSeconds = 60
	soundMaxSeconds  = 180
	soundMaxRate     = 48000
	soundHeaderBytes = 44
	soundMaxBytes    = soundHeaderBytes + soundMaxSeconds*soundMaxRate*2*2
)

var (
	soundShard   = regexp.MustCompile(`^sdmnt[a-z0-9]+\.oaiusercontent\.com$`)
	soundWAVName = regexp.MustCompile(`^(?:sound|music)-[0-9]{1,3}(?:\.[0-9]{1,2})?s-[0-9a-f]{12}\.wav$`)
	errSoundFile = errors.New("unverified Sound audio file")
)

// SoundLink is only decoded from a successful upstream Sound result.
// Never serialize the signed URL into a client result or error.
type SoundLink struct {
	Name string `json:"name"`
	URI  string `json:"uri"`
	Size int64  `json:"size"`
	Meta struct {
		DownloadURL string `json:"openai/downloadUrl"`
	} `json:"_meta"`
}

type SoundClip struct {
	WAV                 []byte
	Digest              [sha256.Size]byte
	Start, End, Seconds float64
}

func (link SoundLink) valid() bool {
	id, ok := strings.CutPrefix(link.URI, fileURIPrefix)
	raw := link.Meta.DownloadURL
	if !ok || !validFileID(id) || !soundWAVName.MatchString(link.Name) ||
		link.Size <= soundHeaderBytes || link.Size > soundMaxBytes ||
		len(raw) > 8192 || strings.ContainsAny(raw, "\\# \t\r\n") {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.User == nil && soundShard.MatchString(u.Host) &&
		strings.HasSuffix(u.Path, "/raw") && u.Query().Get("sig") != ""
}

// Share both transient upload quotas (including the same user's other keys)
// and the working-memory limit. There is no stored file or expiry timer:
// the HTTP handler's ReleaseAll refunds both after MCP serialization.
func (l *WorkingLease) reserveSound(owner OwnerHash, size int64) error {
	if l == nil || l.store == nil || owner == (OwnerHash{}) {
		return NewMemoryLimitError()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Raw part, base64 and overlapping JSON-RPC buffers, plus streaming scratch.
	n := size*5 + workingReadChunkBytes
	if l.soundHeld != 0 || l.store.reserve(owner, n) != reserveOK {
		return NewMemoryLimitError()
	}
	if !l.store.reserveWorking(n) {
		l.store.release(owner, n)
		return NewMemoryLimitError()
	}
	l.soundOwner, l.soundHeld = owner, n
	return nil
}

func (r Remote) SoundWAV(ctx context.Context, owner OwnerHash, link SoundLink, part int) (*SoundClip, error) {
	if r.Do == nil || !link.valid() || part < 0 || part >= soundMaxSeconds/soundPartSeconds {
		return nil, errSoundFile
	}
	ctx, cancel := withStageTimeout(ctx, blobAttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.Meta.DownloadURL, nil)
	if err != nil {
		return nil, errSoundFile
	}
	// The signed URL is the only authority required at the blob origin.
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := r.Do(req)
	if err != nil {
		return nil, errSoundFile
	}
	defer closeBody(resp)
	enc := resp.Header.Get("Content-Encoding")
	if resp.StatusCode != http.StatusOK || resp.Uncompressed || (enc != "" && enc != "identity") ||
		(resp.ContentLength >= 0 && resp.ContentLength != link.Size) {
		return nil, errSoundFile
	}
	return readSoundWAV(resp.Body, link.Size, part, WorkingLeaseFromContext(ctx), owner)
}

func readSoundWAV(body io.Reader, size int64, part int, lease *WorkingLease, owner OwnerHash) (*SoundClip, error) {
	hash := sha256.New()
	r := io.TeeReader(body, hash)
	var header [soundHeaderBytes]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, errSoundFile
	}
	le := binary.LittleEndian
	channels := int64(le.Uint16(header[22:]))
	rate := int64(le.Uint32(header[24:]))
	align := channels * 2
	perSecond := align * rate
	pcm := size - soundHeaderBytes
	if string(header[:4]) != "RIFF" || int64(le.Uint32(header[4:])) != size-8 ||
		string(header[8:16]) != "WAVEfmt " || le.Uint32(header[16:]) != 16 || le.Uint16(header[20:]) != 1 ||
		channels < 1 || channels > 2 || rate < 8000 || rate > soundMaxRate || le.Uint16(header[34:]) != 16 ||
		int64(le.Uint32(header[28:])) != perSecond || int64(le.Uint16(header[32:])) != align ||
		string(header[36:40]) != "data" || int64(le.Uint32(header[40:])) != pcm ||
		pcm <= 0 || pcm%align != 0 || pcm > soundMaxSeconds*perSecond {
		return nil, errSoundFile
	}
	start := int64(part) * soundPartSeconds * perSecond
	end := min(pcm, start+soundPartSeconds*perSecond)
	if start < 0 || start >= end {
		return nil, errSoundFile
	}
	if err := lease.reserveSound(owner, soundHeaderBytes+end-start); err != nil {
		return nil, err
	}
	if _, err := io.CopyN(io.Discard, r, start); err != nil {
		return nil, errSoundFile
	}
	wav := make([]byte, soundHeaderBytes+end-start)
	copy(wav, header[:])
	if _, err := io.ReadFull(r, wav[soundHeaderBytes:]); err != nil {
		return nil, errSoundFile
	}
	if n, err := io.Copy(io.Discard, io.LimitReader(r, pcm-end+1)); err != nil || n != pcm-end {
		return nil, errSoundFile
	}
	// Only the length fields change when returning a slice; no resampling.
	le.PutUint32(wav[4:], uint32(len(wav)-8))
	le.PutUint32(wav[40:], uint32(len(wav)-soundHeaderBytes))
	clip := &SoundClip{WAV: wav, Start: float64(start) / float64(perSecond),
		End: float64(end) / float64(perSecond), Seconds: float64(pcm) / float64(perSecond)}
	_ = hash.Sum(clip.Digest[:0])
	return clip, nil
}
