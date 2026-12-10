package work

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	inputDir   = "inputs"
	effectsDir = "effects"
)

type Files struct {
	root   string
	inputs *os.Root
}

func OpenFiles(path string) (*Files, error) {
	if path == "" {
		return nil, errors.New("a work directory is required")
	}
	full, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(full, 0700); err != nil {
		return nil, err
	}
	for _, child := range []string{inputDir, effectsDir} {
		if err := os.Mkdir(filepath.Join(full, child), 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		info, err := os.Lstat(filepath.Join(full, child))
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("work path %s must be a directory", child)
		}
	}
	existing, err := os.ReadDir(filepath.Join(full, effectsDir))
	if err != nil {
		return nil, err
	}
	if len(existing) != 0 {
		return nil, errors.New("effects directory is not empty; start with a fresh run directory")
	}
	inputs, err := os.OpenRoot(filepath.Join(full, inputDir))
	if err != nil {
		return nil, err
	}
	return &Files{root: full, inputs: inputs}, nil
}

func (f *Files) Root() string { return f.root }

func (f *Files) Close() error {
	return f.inputs.Close()
}

func (f *Files) OpenInput(name string) (*os.File, error) {
	if !NameOK(name) {
		return nil, errors.New("invalid input name")
	}
	// Reject devices, directories and other special files before reading.
	info, err := f.inputs.Stat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxFileBytes {
		return nil, errors.New("input must be a regular file within the byte limit")
	}
	file, err := f.inputs.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		file.Close()
		return nil, errors.New("input changed while opening")
	}
	return file, nil
}

type PendingFile struct {
	final    string
	fullPath string
}

func (f *Files) Stage(identity Identity, payload []byte) (*PendingFile, error) {
	if len(payload) > MaxTextBytes {
		return nil, errors.New("effect exceeds payload budget")
	}
	prefix := fmt.Sprintf(".stage-%d-%d-", identity.Job, identity.Attempt)
	file, err := os.CreateTemp(filepath.Join(f.root, effectsDir), prefix)
	if err != nil {
		return nil, err
	}
	staged := &PendingFile{
		fullPath: file.Name(),
		final:    fmt.Sprintf("job-%020d.txt", identity.Job),
	}
	written, err := file.Write(payload)
	if err == nil && written != len(payload) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		staged.Discard()
		return nil, err
	}
	return staged, nil
}

func (p *PendingFile) Publish() error {
	// Link is atomic and refuses an existing target for the same job.
	return os.Link(p.fullPath, filepath.Join(filepath.Dir(p.fullPath), p.final))
}

func (p *PendingFile) Discard() {
	_ = os.Remove(p.fullPath)
}

func EffectIndex(root string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(root, effectsDir))
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), "job-") {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

// EffectIdentity reads a committed effect back from a run directory and
// reports its size and SHA-256 digest. It exists so the supervisor can project
// the durable file identity onto a job that reached its terminal decision
// before the worker physically released its slot.
func EffectIdentity(root, name string) (int64, string, error) {
	if !NameOK(name) {
		return 0, "", errors.New("invalid effect name")
	}
	path := filepath.Join(root, effectsDir, name)
	info, err := os.Lstat(path)
	if err != nil {
		return 0, "", err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxTextBytes {
		return 0, "", errors.New("effect is not a regular file within the byte limit")
	}
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, io.LimitReader(file, MaxTextBytes+1))
	if err != nil {
		return 0, "", err
	}
	if size > MaxTextBytes {
		return 0, "", errors.New("effect exceeds the payload budget")
	}
	return size, hex.EncodeToString(hash.Sum(nil)), nil
}
