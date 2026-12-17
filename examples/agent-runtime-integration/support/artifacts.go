package nativesupport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// ValidateArtifact requires a declared relative regular-file descriptor within its byte limit.
func ValidateArtifact(value Artifact, limit int64) error {
	if value.Path == "" || value.Path == "." || filepath.IsAbs(value.Path) ||
		filepath.Clean(value.Path) != value.Path || value.Path == ".." ||
		strings.HasPrefix(value.Path, ".."+string(filepath.Separator)) ||
		!regexp.MustCompile("^[a-f0-9]{64}$").MatchString(value.SHA256) ||
		value.Bytes < 0 || value.Bytes > limit {
		return fmt.Errorf("invalid declared artifact descriptor")
	}
	return nil
}

// InlineArtifact identifies bounded returned bytes without changing an application's schema.
func InlineArtifact(name, raw string, limit int64) (Artifact, error) {
	hash := sha256.Sum256([]byte(raw))
	value := Artifact{name, hex.EncodeToString(hash[:]), int64(len(raw))}
	return value, ValidateArtifact(value, limit)
}

// CollectArtifacts validates bounded regular outputs after native process stop.
func CollectArtifacts(ctx context.Context, root string, paths []string) ([]Artifact, error) {
	for _, directory := range []string{filepath.Dir(filepath.Dir(root)), filepath.Dir(root), root} {
		info, err := os.Lstat(directory)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("artifact root must contain only real directories")
		}
	}
	result := []Artifact{}
	seen := map[string]bool{}
	var total int64
	for _, name := range paths {
		if name == "" || name == "." || filepath.IsAbs(name) || filepath.Clean(name) != name || name == ".." || strings.HasPrefix(name, ".."+string(filepath.Separator)) {
			return nil, fmt.Errorf("artifact path must stay within the job workspace")
		}
		parent := root
		for _, part := range strings.Split(name, string(filepath.Separator)) {
			parent = filepath.Join(parent, part)
			info, err := os.Lstat(parent)
			if err != nil || info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("missing or symbolic artifact path")
			}
		}
		err := filepath.WalkDir(filepath.Join(root, name), func(path string, item fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			info, err := item.Info()
			if err != nil {
				return err
			}
			if info.IsDir() {
				return nil
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("artifact is not a regular file")
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if seen[relative] {
				return fmt.Errorf("overlapping artifact selections")
			}
			seen[relative] = true
			if len(result) >= 5000 || info.Size() > 16*1024*1024-total {
				return fmt.Errorf("artifact count or bytes exceed the collection limit")
			}
			file, err := os.Open(path)
			if err != nil {
				return err
			}
			hash := sha256.New()
			size, readErr := io.Copy(hash, io.LimitReader(file, 16*1024*1024-total+1))
			closeErr := file.Close()
			if readErr != nil {
				return readErr
			}
			if closeErr != nil {
				return closeErr
			}
			if size != info.Size() || total+size > 16*1024*1024 {
				return fmt.Errorf("artifact changed or exceeded its limit")
			}
			total += size
			artifact := Artifact{filepath.ToSlash(relative), hex.EncodeToString(hash.Sum(nil)), size}
			if err := ValidateArtifact(artifact, 16*1024*1024); err != nil {
				return err
			}
			result = append(result, artifact)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no declared artifact files were produced")
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Path < result[j].Path })
	return result, nil
}
