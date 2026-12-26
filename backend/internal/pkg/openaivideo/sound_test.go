package openaivideo

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func soundTestClip(seconds int) ([]byte, SoundLink) {
	wav := append([]byte("RIFF....WAVEfmt \x10\x00\x00\x00\x01\x00\x02\x00\x80\xbb\x00\x00\x00\xee\x02\x00\x04\x00\x10\x00data...."), make([]byte, seconds*192000)...)
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	binary.LittleEndian.PutUint32(wav[40:], uint32(len(wav)-44))
	for i := 0; i < seconds; i++ {
		wav[44+i*192000] = byte(i + 1)
	}
	link := SoundLink{Name: "sound-1s-abcdef123456.wav", URI: "sediment://file_test", Size: int64(len(wav))}
	link.Meta.DownloadURL = "https://sdmntaz01.oaiusercontent.com/files/blob/raw?sig=PRIVATE"
	return wav, link
}

func TestSoundWAVLosslessParts(t *testing.T) {
	store := NewStore()
	defer store.Stop()
	owner, _ := AppMediaOwner(1, 2, "member")
	wav, link := soundTestClip(180)
	link.Name = "music-180.00s-abcdef123456.wav"
	digest := sha256.Sum256(wav)
	remote := Remote{Do: func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodGet, req.Method)
		require.Equal(t, "identity", req.Header.Get("Accept-Encoding"))
		require.Empty(t, req.Header.Get("Authorization"))
		require.Empty(t, req.Header.Get("ChatGPT-Account-ID"))
		return &http.Response{StatusCode: 200, ContentLength: -1, Body: io.NopCloser(bytes.NewReader(wav))}, nil
	}}
	for part := range 3 {
		lease := store.NewWorkingLease()
		got, err := remote.SoundWAV(WithWorkingLease(t.Context(), lease), owner, link, part)
		require.NoError(t, err)
		require.Equal(t, digest, got.Digest)
		require.Equal(t, 180.0, got.Seconds)
		require.Equal(t, float64(part*60), got.Start)
		require.Equal(t, got.Start+60, got.End)
		require.True(t, validWAV(got.WAV))
		require.LessOrEqual(t, len(got.WAV), maxStagedAudioBytes)
		require.Equal(t, len(got.WAV)-8, int(binary.LittleEndian.Uint32(got.WAV[4:])))
		require.Equal(t, len(got.WAV)-44, int(binary.LittleEndian.Uint32(got.WAV[40:])))
		require.True(t, bytes.Equal(got.WAV[44:], wav[44+part*60*192000:44+(part+1)*60*192000]))
		require.Positive(t, store.WorkingUsed())
		require.Equal(t, store.WorkingUsed(), usedBytes(store))
		lease.ReleaseAll()
		require.Zero(t, store.WorkingUsed())
		require.Zero(t, usedBytes(store))
		require.Empty(t, store.files)
	}
}

func TestSoundWAVLimitsAndRelease(t *testing.T) {
	store := NewStore()
	defer store.Stop()
	alice, _ := AppMediaOwner(1, 2, "member")
	sameUser, _ := AppMediaOwner(1, 4, "other")
	bob, _ := AppMediaOwner(3, 2, "member")
	wav, link := soundTestClip(1)
	reserve := func(owner OwnerHash) (*WorkingLease, error) {
		lease := store.NewWorkingLease()
		_, err := readSoundWAV(bytes.NewReader(wav), link.Size, 0, lease, owner)
		return lease, err
	}
	a, err := reserve(alice)
	require.NoError(t, err)
	n := usedBytes(store)
	store.maxUserBytes = n
	store.maxTotal = 2 * n
	store.maxWorking = n
	_, err = reserve(sameUser)
	require.Error(t, err)
	_, err = reserve(bob)
	require.Error(t, err)
	require.Equal(t, n, usedBytes(store))
	store.maxWorking = 3 * n
	_, err = reserve(sameUser)
	require.Error(t, err)
	b, err := reserve(bob)
	require.NoError(t, err)
	store.maxUserBytes = 2 * n
	_, err = reserve(sameUser)
	require.Error(t, err)
	a.ReleaseAll()
	a.ReleaseAll()
	require.Equal(t, n, usedBytes(store))
	c, err := reserve(sameUser)
	require.NoError(t, err)
	b.ReleaseAll()
	c.ReleaseAll()
	require.Empty(t, store.users)
	require.Empty(t, store.owners)
	require.Zero(t, store.pending)
	require.Zero(t, usedBytes(store))
	require.Zero(t, store.WorkingUsed())
}

func TestSoundWAVRejectsUntrustedLink(t *testing.T) {
	_, link := soundTestClip(1)
	for _, raw := range []string{
		"http://sdmnt1.oaiusercontent.com/x/raw?sig=x", "https://evil.example/x/raw?sig=x",
		"https://sdmnt1.oaiusercontent.com.example/x/raw?sig=x", "https://sdmnt1.oaiusercontent.com@evil.example/x/raw?sig=x",
		"https://user@sdmnt1.oaiusercontent.com/x/raw?sig=x", "https://sdmnt1.oaiusercontent.com:9443/x/raw?sig=x",
		"https://sdmnt1.oaiusercontent.com/x/raw", "https://sdmnt1.oaiusercontent.com/x/raw?sig=x#bad",
		"https://sdmnt1.oaiusercontent.com/x/notraw?sig=x", "https://127.0.0.1/x/raw?sig=x",
	} {
		c := link
		c.Meta.DownloadURL = raw
		require.False(t, c.valid(), raw)
	}
	for _, change := range []func(*SoundLink){
		func(c *SoundLink) { c.Name = "sound-1s-abcdef123456.dat" },
		func(c *SoundLink) { c.URI = "sediment://file_../other" },
		func(c *SoundLink) { c.Size = soundMaxBytes + 1 },
		func(c *SoundLink) { c.Size = -1 },
	} {
		c := link
		change(&c)
		require.False(t, c.valid())
	}
}

func TestSoundWAVRejectsMalformedDownload(t *testing.T) {
	store := NewStore()
	defer store.Stop()
	owner, _ := AppMediaOwner(1, 2, "member")
	wav, link := soundTestClip(1)
	for _, tc := range []struct {
		name string
		edit func(*http.Response)
	}{
		{"redirect", func(r *http.Response) { r.StatusCode = 302 }},
		{"partial", func(r *http.Response) { r.StatusCode = 206 }},
		{"encoding", func(r *http.Response) { r.Header.Set("Content-Encoding", "gzip") }},
		{"size", func(r *http.Response) { r.ContentLength = 33 }},
		{"empty", func(r *http.Response) { r.Body = http.NoBody }},
		{"short", func(r *http.Response) { r.Body = io.NopCloser(bytes.NewReader(wav[:len(wav)-1])) }},
		{"long", func(r *http.Response) {
			r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(wav), bytes.NewReader([]byte{0})))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := store.NewWorkingLease()
			calls := 0
			remote := Remote{Do: func(*http.Request) (*http.Response, error) {
				calls++
				r := &http.Response{StatusCode: 200, Header: make(http.Header), ContentLength: -1, Body: io.NopCloser(bytes.NewReader(wav))}
				tc.edit(r)
				return r, nil
			}}
			clip, err := remote.SoundWAV(WithWorkingLease(t.Context(), lease), owner, link, 0)
			require.Error(t, err)
			require.Nil(t, clip)
			require.Equal(t, 1, calls)
			lease.ReleaseAll()
			require.Zero(t, usedBytes(store))
			require.Zero(t, store.WorkingUsed())
		})
	}
	for _, index := range []int{0, 4, 8, 12, 16, 20, 22, 24, 28, 32, 34, 36, 40} {
		bad := bytes.Clone(wav)
		bad[index]++
		lease := store.NewWorkingLease()
		_, err := readSoundWAV(bytes.NewReader(bad), link.Size, 0, lease, owner)
		lease.ReleaseAll()
		require.Error(t, err, index)
	}
	remote := Remote{Do: func(r *http.Request) (*http.Response, error) {
		return nil, errors.New(r.URL.String())
	}}
	_, err := remote.SoundWAV(t.Context(), owner, link, 0)
	require.ErrorIs(t, err, errSoundFile)
	require.NotContains(t, err.Error(), "PRIVATE")
}
