package upstreamrecord

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// One encrypted file per capture. A shared staging budget is separate from
// retention: unsettled normal traffic must never evict a completed error.
const (
	maxStagedBytes  = 512 << 20
	maxCaptureBytes = 256 << 20
	maxPoolFiles    = 40000 // Leave room for the other pool, in-flight files and legacy segments.
)

var poolName = regexp.MustCompile(`^([0-9]{8}T[0-9]{6}\.[0-9]{9})-([0-9a-f]{32})\.(normal\.oaicapture|error\.oaicapture|pending)$`)

type pendingCapture struct {
	file *os.File
	size int64
}

type retained struct {
	name string
	size int64
}

type pool struct {
	files       []retained
	size, limit int64
}

type rollingArchive struct {
	dir            string
	normal, failed pool
	interrupted    []retained
	staged         int64
	open           map[*pendingCapture]struct{}
}

func newRollingArchive(opts Options) *rollingArchive {
	return &rollingArchive{
		dir:    opts.Directory,
		normal: pool{limit: opts.MaxBytes},
		failed: pool{limit: opts.ErrorMaxBytes},
		open:   make(map[*pendingCapture]struct{}),
	}
}

func (r *rollingArchive) closePending() {
	for part := range r.open {
		_ = part.file.Close()
		delete(r.open, part)
	}
}

func (p *pool) add(f retained) {
	p.files = append(p.files, f)
	p.size += f.size
}

// Ignore old mixed segments and any names not owned by this writer, even
// if the extension matches. They cannot safely be assigned to a pool.
func (r *rollingArchive) index(info os.FileInfo) {
	m := poolName.FindStringSubmatch(info.Name())
	if m == nil {
		return
	}
	f := retained{name: info.Name(), size: info.Size()}
	switch m[3] {
	case "normal.oaicapture":
		r.normal.add(f)
	case "error.oaicapture":
		r.failed.add(f)
	case "pending":
		r.interrupted = append(r.interrupted, f)
	}
}

func (r *rollingArchive) resume() error {
	// A previous crash can leave a prefix without capture_end. Keep it
	// inspectable, but never synthesize an end event or claim completeness.
	for _, f := range r.interrupted {
		dst := strings.TrimSuffix(f.name, ".pending") + ".error" + archiveSuffix
		if err := r.publish(f.name, dst); err != nil {
			return err
		}
		r.failed.add(retained{name: dst, size: f.size})
		slog.Warn("openai_recording_gap", "reason", "interrupted_capture", "file", dst)
	}
	r.interrupted = nil
	for _, p := range []*pool{&r.normal, &r.failed} {
		slices.SortFunc(p.files, func(a, b retained) int { return strings.Compare(a.name, b.name) })
		if err := p.trim(r.dir); err != nil {
			return err
		}
	}
	return nil
}

func (r *rollingArchive) publish(src, dst string) error {
	target := filepath.Join(r.dir, dst)
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		return errors.New("recording destination already exists or unavailable")
	}
	return os.Rename(filepath.Join(r.dir, src), target)
}

func (p *pool) trim(dir string) error {
	// Always keep the newest whole capture, even if it alone is over target.
	for len(p.files) > 1 && (p.size > p.limit || len(p.files) > maxPoolFiles) {
		old := p.files[0]
		path := filepath.Join(dir, old.name)
		info, err := os.Lstat(path)
		if err == nil {
			if !info.Mode().IsRegular() || info.Size() != old.size {
				return errors.New("recording changed outside the writer")
			}
			err = os.Remove(path)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		p.files[0] = retained{}
		p.files = p.files[1:]
		p.size -= old.size
	}
	return nil
}

func captureName(id, suffix string) string {
	return time.Now().UTC().Format("20060102T150405.000000000") + "-" + id + "." + suffix
}

func (r *rollingArchive) write(c *Capture, frame []byte, end *Summary) error {
	part := c.pendingFile
	if part == nil {
		path := filepath.Join(r.dir, captureName(c.id, "pending"))
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		part = &pendingCapture{file: file}
		c.pendingFile = part
		r.open[part] = struct{}{}
		frame = append([]byte(archiveMagic), frame...)
	} else if end == nil && (part.size+int64(len(frame)) > maxCaptureBytes || r.staged+int64(len(frame)) > maxStagedBytes) {
		// Start and end records have reserved space. Do not discard the error
		// summary merely because a large request exhausted the staging budget.
		c.MarkIncomplete("staging_limit")
		return nil
	}
	n, err := part.file.Write(frame)
	r.staged += int64(n)
	part.size += int64(n)
	if err != nil || end == nil {
		return err
	}
	r.staged -= part.size
	c.pendingFile = nil
	delete(r.open, part)
	src := filepath.Base(part.file.Name())
	if err := errors.Join(part.file.Sync(), part.file.Close()); err != nil {
		return err
	}
	p, kind := &r.normal, "normal"
	if end.Failure != "" {
		p, kind = &r.failed, "error"
	}
	name := captureName(c.id, kind+archiveSuffix)
	if err := r.publish(src, name); err != nil {
		return err
	}
	p.add(retained{name: name, size: part.size})
	return p.trim(r.dir)
}
