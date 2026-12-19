package logging

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/regexp"
	"github.com/gofrs/flock"
	log "github.com/sirupsen/logrus"
)

const logDirCleanerInterval = time.Minute

var logDirCleanerCancel context.CancelFunc

// A final log is visible while its request and response spools are being merged.
var publishingLogs sync.Map

func protectPublishingLog(file *os.File) func() {
	path, _ := filepath.Abs(file.Name())
	publishingLogs.Store(path, struct{}{})
	return func() { publishingLogs.Delete(path) }
}

var (
	requestPartsDir = regexp.MustCompile(`^request-log-parts-(api-request|api-response|websocket-timeline|api-websocket-timeline|request-body)-[0-9]+$`)
	requestPartFile = regexp.MustCompile(`^(part|request|body)-[0-9]+\.tmp$`)
	requestBodyTemp = regexp.MustCompile(`^(request|response)-body-[0-9]+\.tmp$`)
)

// A process exit releases the lock even if the request never reached Finalize.
// Older versions left the same part directories without a lock file.
func cleanupAbandonedLogParts(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		log.WithError(err).Warn("logging: cannot scan request log parts")
	}
	for _, entry := range entries {
		if !entry.IsDir() || !requestPartsDir.MatchString(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		parts, err := os.ReadDir(path)
		if err != nil {
			continue
		}
		owned := true
		for _, part := range parts {
			if !part.Type().IsRegular() || (part.Name() != ".active" && !requestPartFile.MatchString(part.Name())) {
				owned = false
				break
			}
		}
		if !owned {
			continue
		}
		lock := flock.New(filepath.Join(path, ".active"))
		if locked, err := lock.TryLock(); err != nil || !locked {
			continue
		}
		if err := lock.Close(); err != nil {
			log.WithError(err).Warn("logging: cannot close request log lock")
			continue
		}
		if err := os.RemoveAll(path); err != nil {
			log.WithError(err).Warn("logging: cannot remove abandoned request log parts")
		}
	}
}

func configureLogDirCleanerLocked(logDir string, maxTotalSizeMB int, protectedPath string) {
	stopLogDirCleanerLocked()

	if maxTotalSizeMB <= 0 {
		return
	}

	maxBytes := int64(maxTotalSizeMB) * 1024 * 1024
	if maxBytes <= 0 {
		return
	}

	dir := strings.TrimSpace(logDir)
	if dir == "" {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	logDirCleanerCancel = cancel
	go runLogDirCleaner(ctx, filepath.Clean(dir), maxBytes, strings.TrimSpace(protectedPath))
}

func stopLogDirCleanerLocked() {
	if logDirCleanerCancel == nil {
		return
	}
	logDirCleanerCancel()
	logDirCleanerCancel = nil
}

func runLogDirCleaner(ctx context.Context, logDir string, maxBytes int64, protectedPath string) {
	ticker := time.NewTicker(logDirCleanerInterval)
	defer ticker.Stop()

	cleanOnce := func() {
		deleted, errClean := enforceLogDirSizeLimit(logDir, maxBytes, protectedPath)
		if errClean != nil {
			log.WithError(errClean).Warn("logging: failed to enforce log directory size limit")
			return
		}
		if deleted > 0 {
			log.Debugf("logging: removed %d old log file(s) to enforce log directory size limit", deleted)
		}
	}

	cleanOnce()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleanOnce()
		}
	}
}

func enforceLogDirSizeLimit(logDir string, maxBytes int64, protectedPath string) (int, error) {
	if maxBytes <= 0 {
		return 0, nil
	}

	dir := strings.TrimSpace(logDir)
	if dir == "" {
		return 0, nil
	}
	dir = filepath.Clean(dir)

	entries, errRead := os.ReadDir(dir)
	if errRead != nil {
		if os.IsNotExist(errRead) {
			return 0, nil
		}
		return 0, errRead
	}

	protected := strings.TrimSpace(protectedPath)
	if protected != "" {
		protected = filepath.Clean(protected)
	}

	type logFile struct {
		path    string
		size    int64
		modTime time.Time
	}

	var (
		files []logFile
		total int64
	)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			if requestPartsDir.MatchString(name) {
				parts, err := os.ReadDir(filepath.Join(dir, name))
				if err != nil && !os.IsNotExist(err) {
					log.WithError(err).Warn("logging: cannot measure request log parts")
				}
				for _, part := range parts {
					if info, err := part.Info(); err == nil && info.Mode().IsRegular() && requestPartFile.MatchString(part.Name()) {
						total += info.Size()
					}
				}
			}
			continue
		}
		if !isLogFileName(name) && !requestBodyTemp.MatchString(name) {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil {
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		total += info.Size()
		// In-flight bodies consume space but only completed logs can be evicted.
		if info.Size() == 0 || !isLogFileName(name) {
			continue
		}
		path := filepath.Join(dir, name)
		files = append(files, logFile{
			path:    path,
			size:    info.Size(),
			modTime: info.ModTime(),
		})
	}

	if total <= maxBytes {
		return 0, nil
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].modTime.Before(files[j].modTime)
	})

	deleted := 0
	for _, file := range files {
		if total <= maxBytes {
			break
		}
		if protected != "" && filepath.Clean(file.path) == protected {
			continue
		}
		absolute, _ := filepath.Abs(file.path)
		if _, active := publishingLogs.Load(absolute); active {
			continue
		}
		if errRemove := os.Remove(file.path); errRemove != nil {
			log.WithError(errRemove).Warnf("logging: failed to remove old log file: %s", filepath.Base(file.path))
			continue
		}
		total -= file.size
		deleted++
	}

	return deleted, nil
}

func isLogFileName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	return strings.HasSuffix(lower, ".log") || strings.HasSuffix(lower, ".log.gz")
}
