package indexer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const (
	maxFileSize = 1 * 1024 * 1024 // 1 MB
)

// MinifiedPatterns lists patterns for minified files to skip by default
var MinifiedPatterns = []string{
	".min.js",
	".min.css",
	".bundle.js",
	".bundle.css",
}

// isMinifiedFile checks if a file is a minified file based on naming patterns
func isMinifiedFile(path string) bool {
	lowerPath := strings.ToLower(path)
	for _, pattern := range MinifiedPatterns {
		if strings.HasSuffix(lowerPath, pattern) {
			return true
		}
	}
	return false
}

// SupportedExtensions lists file extensions to index
var SupportedExtensions = map[string]bool{
	".go":     true,
	".js":     true,
	".ts":     true,
	".jsx":    true,
	".tsx":    true,
	".py":     true,
	".rb":     true,
	".java":   true,
	".c":      true,
	".cpp":    true,
	".cc":     true,
	".cxx":    true,
	".h":      true,
	".hpp":    true,
	".hxx":    true,
	".cs":     true,
	".php":    true,
	".rs":     true,
	".swift":  true,
	".kt":     true,
	".scala":  true,
	".vue":    true,
	".svelte": true,
	".html":   true,
	".css":    true,
	".scss":   true,
	".less":   true,
	".sql":    true,
	".sh":     true,
	".bash":   true,
	".zsh":    true,
	".yaml":   true,
	".yml":    true,
	".json":   true,
	".xml":    true,
	".md":     true,
	".txt":    true,
	".toml":   true,
	".ini":    true,
	".cfg":    true,
	".conf":   true,
	".env":    true,
	".lua":    true,
	".r":      true,
	".R":      true,
	".dart":   true,
	".ex":     true,
	".exs":    true,
	".erl":    true,
	".clj":    true,
	".hs":     true,
	".ml":     true,
	".fs":     true,
	".elm":    true,
	".nim":    true,
	".zig":    true,
	".proto":  true,
	".tf":     true,
	".hcl":    true,
	".pas":    true, // Pascal source file
	".dpr":    true, // Delphi project file
}

type FileInfo struct {
	Path        string
	Size        int64
	ModTime     int64
	ModTimeNano int64
	Hash        string
	Content     string
}

type FileMeta struct {
	IsSymlink   bool
	Path        string
	Size        int64
	ModTime     int64
	ModTimeNano int64
}

type Scanner struct {
	root      string
	ignore    *IgnoreMatcher
	extraExts map[string]bool
	readFile  func(string) ([]byte, error) // Optional reader override for focused I/O tests.
}

func NewScanner(root string, ignore *IgnoreMatcher) *Scanner {
	return &Scanner{
		root:   root,
		ignore: ignore,
	}
}

// WithCustomExtensions returns the scanner with the given extensions added to
// the set of extensions it will index, on top of SupportedExtensions. Entries
// must include the leading dot ("." e.g., ".tengo"); they are normalized to
// lowercase and entries missing the dot or empty are silently dropped.
func (s *Scanner) WithCustomExtensions(exts []string) *Scanner {
	for _, raw := range exts {
		ext := strings.ToLower(strings.TrimSpace(raw))
		if ext == "" || !strings.HasPrefix(ext, ".") {
			continue
		}
		if s.extraExts == nil {
			s.extraExts = make(map[string]bool)
		}
		s.extraExts[ext] = true
	}
	return s
}

func (s *Scanner) isSupported(ext string) bool {
	if SupportedExtensions[ext] {
		return true
	}
	return s.extraExts[ext]
}

// ShouldIndex reports whether scanMetadata would enumerate an existing file.
// relPath is relative to the scanner root.
func (s *Scanner) ShouldIndex(relPath string) bool {
	allowed, err := s.ShouldIndexChecked(relPath)
	return err == nil && allowed
}

func (s *Scanner) ShouldIndexChecked(relPath string) (bool, error) {
	allowed, err := s.AllowsPath(relPath)
	if err != nil || !allowed {
		return false, err
	}
	if !s.isSupported(strings.ToLower(filepath.Ext(relPath))) || isMinifiedFile(relPath) {
		return false, nil
	}
	info, err := os.Stat(filepath.Join(s.root, relPath))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !info.IsDir() && info.Size() <= maxFileSize, nil
}

// ScanMetadata scans indexable files and returns only file metadata.
// It avoids reading file contents and hash computation for a faster first pass.
func (s *Scanner) ScanMetadata() ([]FileMeta, []string, error) {
	return s.scanMetadata(context.Background(), false)
}

// ScanMetadataContext rejects partial walks so they cannot authorize a git skip.
func (s *Scanner) ScanMetadataContext(ctx context.Context) ([]FileMeta, []string, error) {
	return s.scanMetadata(ctx, true)
}

func (s *Scanner) scanMetadata(ctx context.Context, strict bool) ([]FileMeta, []string, error) {
	var files []FileMeta
	var skipped []string

	err := filepath.WalkDir(s.root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if path != s.root && os.IsNotExist(err) {
				return nil
			}
			if s.ignore != nil && s.ignore.policy != nil {
				return &PathPolicyError{Root: s.root, Path: path, Err: err}
			}
			if strict {
				return err
			}
			return nil // Skip files we can't access
		}

		relPath, err := filepath.Rel(s.root, path)
		if err != nil {
			return nil
		}

		// Handle directories: use ShouldSkipDir to respect .grepaiignore negations
		if d.IsDir() {
			skip, policyErr := s.ignore.ShouldSkipDirChecked(relPath)
			if policyErr != nil {
				return policyErr
			}
			if skip {
				return filepath.SkipDir
			}
			return nil // Descend into the directory
		}

		// Skip ignored files
		ignored, policyErr := s.ignore.ShouldIgnoreChecked(relPath)
		if policyErr != nil {
			return policyErr
		}
		if ignored {
			return nil
		}

		// Check extension
		ext := strings.ToLower(filepath.Ext(path))
		if !s.isSupported(ext) {
			return nil
		}

		// Skip minified files
		if isMinifiedFile(relPath) {
			skipped = append(skipped, relPath+" (minified)")
			return nil
		}

		info, err := d.Info()
		if err != nil {
			if path != s.root && os.IsNotExist(err) {
				return nil
			}
			if s.ignore != nil && s.ignore.policy != nil {
				return &PathPolicyError{Root: s.root, Path: path, Err: err}
			}
			if strict {
				return err
			}
			return nil
		}
		isSymlink := d.Type()&os.ModeSymlink != 0
		if isSymlink {
			// The alias path already passed policy; a target I/O failure is not a
			// policy failure and must not stop the watcher.
			info, err = os.Stat(path)
			if os.IsNotExist(err) {
				return nil
			}
			if err != nil {
				if strict {
					return err
				}
				log.Printf("Skipping symlink %s: %v", relPath, err)
				return nil
			}
		}

		if info.IsDir() {
			return nil // Never descend through a directory symlink.
		}

		// Skip large files
		if info.Size() > maxFileSize {
			skipped = append(skipped, relPath+" (too large)")
			return nil
		}

		files = append(files, FileMeta{
			IsSymlink:   isSymlink,
			Path:        relPath,
			Size:        info.Size(),
			ModTime:     info.ModTime().Unix(),
			ModTimeNano: info.ModTime().UnixNano(),
		})

		return nil
	})

	return files, skipped, err
}

func (s *Scanner) Scan() ([]FileInfo, []string, error) {
	var files []FileInfo
	var skipped []string

	err := filepath.WalkDir(s.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path != s.root && os.IsNotExist(err) {
				return nil
			}
			if s.ignore != nil && s.ignore.policy != nil {
				return &PathPolicyError{Root: s.root, Path: path, Err: err}
			}
			return nil // Skip files we can't access
		}

		relPath, err := filepath.Rel(s.root, path)
		if err != nil {
			return nil
		}

		// Handle directories: use ShouldSkipDir to respect .grepaiignore negations
		if d.IsDir() {
			skip, policyErr := s.ignore.ShouldSkipDirChecked(relPath)
			if policyErr != nil {
				return policyErr
			}
			if skip {
				return filepath.SkipDir
			}
			return nil // Descend into the directory
		}

		// Skip ignored files
		ignored, policyErr := s.ignore.ShouldIgnoreChecked(relPath)
		if policyErr != nil {
			return policyErr
		}
		if ignored {
			return nil
		}

		// Check extension
		ext := strings.ToLower(filepath.Ext(path))
		if !s.isSupported(ext) {
			return nil
		}

		// Skip minified files
		if isMinifiedFile(relPath) {
			skipped = append(skipped, relPath+" (minified)")
			return nil
		}

		info, err := d.Info()
		if err == nil && d.Type()&os.ModeSymlink != 0 {
			info, err = os.Stat(path)
		}
		if err != nil {
			return nil
		}

		if info.IsDir() {
			return nil // Never descend through a directory symlink.
		}

		// Skip large files
		if info.Size() > maxFileSize {
			skipped = append(skipped, relPath+" (too large)")
			return nil
		}

		// Read file content
		content, err := os.ReadFile(path)
		if err != nil {
			return nil
		}

		// Skip binary files
		if !utf8.Valid(content) || containsNull(content) {
			return nil
		}

		// Calculate hash
		hash := sha256.Sum256(content)

		files = append(files, FileInfo{
			Path:        relPath,
			Size:        info.Size(),
			ModTime:     info.ModTime().Unix(),
			ModTimeNano: info.ModTime().UnixNano(),
			Hash:        hex.EncodeToString(hash[:]),
			Content:     string(content),
		})

		return nil
	})

	return files, skipped, err
}

func (s *Scanner) ScanFile(relPath string) (*FileInfo, error) {
	allowed, err := s.AllowsPath(relPath)
	if err != nil || !allowed {
		return nil, err
	}
	absPath := filepath.Join(s.root, relPath)

	// Skip minified files
	if isMinifiedFile(relPath) {
		return nil, nil
	}

	info, err := os.Stat(absPath)
	if err != nil {
		return nil, err
	}

	if info.Size() > maxFileSize {
		return nil, nil // Skip large files
	}

	readFile := s.readFile
	if readFile == nil {
		readFile = os.ReadFile
	}
	content, err := readFile(absPath)
	if err != nil {
		return nil, err
	}

	if !utf8.Valid(content) || containsNull(content) {
		return nil, nil // Skip binary files
	}

	hash := sha256.Sum256(content)

	return &FileInfo{
		Path:        relPath,
		Size:        info.Size(),
		ModTime:     info.ModTime().Unix(),
		ModTimeNano: info.ModTime().UnixNano(),
		Hash:        hex.EncodeToString(hash[:]),
		Content:     string(content),
	}, nil
}

func containsNull(data []byte) bool {
	for _, b := range data {
		if b == 0 {
			return true
		}
	}
	return false
}

func HashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}
