package localfs

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"agentd.dev/agentd/internal/spi"
)

const maxSidecarBytes = 1 << 20

type artifactVersion struct {
	Meta       spi.ArtifactMeta `json:"meta"`
	CreatedAt  time.Time        `json:"created_at"`
	ModifiedAt time.Time        `json:"modified_at"`
}

func (v artifactVersion) ref(key string) spi.ArtifactRef {
	return spi.ArtifactRef{
		Driver: driverName, Key: key, URI: uriPrefix + key,
		SizeBytes: v.Meta.SizeBytes, SHA256: v.Meta.SHA256, CreatedAt: v.CreatedAt,
	}
}

type sidecar struct {
	Current  artifactVersion  `json:"current"`
	Previous *artifactVersion `json:"previous,omitempty"`
}

func publish(dir *os.Root, name, staged string, version artifactVersion) error {
	metadata := sidecar{Current: version}
	old, previous, err := openArtifact(dir, name)
	switch {
	case err == nil:
		old.Close()
		metadata.Previous = &previous
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	if _, err := statRegular(dir, name+metaSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	data, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	if len(data) > maxSidecarBytes {
		return errors.New("artifact metadata exceeds size limit")
	}
	temp, tempName, err := createTemp(dir)
	if err != nil {
		return err
	}
	defer dir.Remove(tempName)
	_, err = temp.Write(data)
	if err := errors.Join(err, temp.Sync(), temp.Close()); err != nil {
		return fmt.Errorf("sync artifact metadata: %w", err)
	}
	// Publish metadata for both versions first. A failed payload rename or a
	// process exit between renames leaves the previous payload readable.
	if err := dir.Rename(tempName, name+metaSuffix); err != nil {
		return fmt.Errorf("publish artifact metadata: %w", err)
	}
	if err := dir.Rename(staged, name); err != nil {
		if metadata.Previous == nil {
			err = errors.Join(err, removeIfPresent(dir, name+metaSuffix))
		}
		return fmt.Errorf("publish artifact: %w", err)
	}
	return nil
}

func createTemp(dir *os.Root) (*os.File, string, error) {
	for {
		name := tempPrefix + rand.Text()
		file, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if !errors.Is(err, fs.ErrExist) {
			return file, name, err
		}
	}
}

func statRegular(dir *os.Root, name string) (fs.FileInfo, error) {
	info, err := dir.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("artifact path %q must be a regular file without symbolic links", name)
	}
	return info, nil
}

func openRegular(dir *os.Root, name string) (*os.File, fs.FileInfo, error) {
	before, err := statRegular(dir, name)
	if err != nil {
		return nil, nil, err
	}
	file, err := dir.Open(name)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil || !os.SameFile(before, info) {
		file.Close()
		return nil, nil, fmt.Errorf("artifact path %q changed while opening", name)
	}
	return file, info, nil
}

func openArtifact(dir *os.Root, name string) (*os.File, artifactVersion, error) {
	file, info, err := openRegular(dir, name)
	if err != nil {
		return nil, artifactVersion{}, err
	}
	version, err := readVersion(dir, name+metaSuffix, file, info)
	if err != nil {
		file.Close()
		return nil, artifactVersion{}, err
	}
	return file, version, nil
}

func readVersion(dir *os.Root, name string, payload *os.File, payloadInfo fs.FileInfo) (artifactVersion, error) {
	file, _, err := openRegular(dir, name)
	if err != nil {
		return artifactVersion{}, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxSidecarBytes+1))
	if err != nil {
		return artifactVersion{}, err
	}
	if len(data) > maxSidecarBytes {
		return artifactVersion{}, errors.New("artifact metadata exceeds size limit")
	}
	var metadata sidecar
	if err := json.Unmarshal(data, &metadata); err != nil {
		return artifactVersion{}, fmt.Errorf("decode artifact metadata: %w", err)
	}
	return metadata.match(payload, payloadInfo)
}

func (s sidecar) match(file *os.File, info fs.FileInfo) (artifactVersion, error) {
	current := s.Current.matches(info)
	previous := s.Previous != nil && s.Previous.matches(info)
	switch {
	case current && previous && s.Current.Meta.SHA256 != s.Previous.Meta.SHA256:
		// Filesystems with coarse timestamps may give equal size and time to
		// distinct versions. Resolve the ambiguity by hashing the open file.
		hash := sha256.New()
		if _, err := io.Copy(hash, file); err != nil {
			return artifactVersion{}, err
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return artifactVersion{}, err
		}
		switch fmt.Sprintf("%x", hash.Sum(nil)) {
		case s.Current.Meta.SHA256:
			return s.Current, nil
		case s.Previous.Meta.SHA256:
			return *s.Previous, nil
		}
	case current:
		return s.Current, nil
	case previous:
		return *s.Previous, nil
	}
	return artifactVersion{}, errors.New("artifact does not match its metadata")
}

func (v artifactVersion) matches(info fs.FileInfo) bool {
	return v.Meta.SHA256 != "" && v.Meta.SizeBytes == info.Size() && v.ModifiedAt.Equal(info.ModTime())
}
