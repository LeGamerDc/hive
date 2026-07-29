package logger

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func Test_newFileOutput_Validation(t *testing.T) {
	tests := []struct {
		name string
		cfg  FileConfig
		want error
	}{
		{"empty path", FileConfig{Name: "app"}, ErrEmptyPath},
		{"empty name", FileConfig{Path: t.TempDir()}, ErrEmptyName},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			if _, err := newFileOutput(&cfg); !errors.Is(err, tt.want) {
				t.Errorf("newFileOutput() = %v, want %v", err, tt.want)
			}
		})
	}
}

func Test_newFileOutput_CreatesMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "logs")
	cfg := FileConfig{Path: dir, Name: "app"}

	out, err := newFileOutput(&cfg)
	if err != nil {
		t.Fatalf("newFileOutput() error = %v", err)
	}
	t.Cleanup(func() { _ = out.Close() })

	if _, err := os.Stat(dir); err != nil {
		t.Errorf("log directory was not created: %v", err)
	}
}

func Test_newFileOutput_FillsZeroRotationValues(t *testing.T) {
	// AddFileOutput 允许只填 Path/Name；直接把 0 透传给 lumberjack 会变成「永久保留」
	cfg := FileConfig{Path: t.TempDir(), Name: "app"}

	out, err := newFileOutput(&cfg)
	if err != nil {
		t.Fatalf("newFileOutput() error = %v", err)
	}
	t.Cleanup(func() { _ = out.Close() })

	if out.logger.MaxSize != defaultMaxSizeMB {
		t.Errorf("MaxSize = %d, want %d", out.logger.MaxSize, defaultMaxSizeMB)
	}
	if out.logger.MaxAge != defaultMaxAgeDays {
		t.Errorf("MaxAge = %d, want %d", out.logger.MaxAge, defaultMaxAgeDays)
	}
	if out.logger.MaxBackups != defaultMaxBackups {
		t.Errorf("MaxBackups = %d, want %d", out.logger.MaxBackups, defaultMaxBackups)
	}
}

func Test_newFileOutput_KeepsExplicitRotationValues(t *testing.T) {
	cfg := FileConfig{Path: t.TempDir(), Name: "app", MaxSize: 5, MaxAge: 2, MaxBackups: 3, Compress: true}

	out, err := newFileOutput(&cfg)
	if err != nil {
		t.Fatalf("newFileOutput() error = %v", err)
	}
	t.Cleanup(func() { _ = out.Close() })

	if out.logger.MaxSize != 5 || out.logger.MaxAge != 2 || out.logger.MaxBackups != 3 || !out.logger.Compress {
		t.Errorf("explicit rotation values were overwritten: %+v", out.logger)
	}
}

func Test_fileOutput_WriteAndRotate(t *testing.T) {
	dir := t.TempDir()
	cfg := FileConfig{Path: dir, Name: "app"}

	out, err := newFileOutput(&cfg)
	if err != nil {
		t.Fatalf("newFileOutput() error = %v", err)
	}
	t.Cleanup(func() { _ = out.Close() })

	if _, err := out.Write([]byte("first\n")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := out.Rotate(); err != nil {
		t.Fatalf("Rotate() error = %v", err)
	}
	if _, err := out.Write([]byte("second\n")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	current := readLogFile(t, dir, "app")
	if strings.Contains(current, "first") || !strings.Contains(current, "second") {
		t.Errorf("current file should only hold post-rotate content, got %q", current)
	}
}

func Test_fileOutput_RotateOnClose(t *testing.T) {
	tests := []struct {
		name          string
		rotateOnClose bool
		wantFiles     int
	}{
		{"disabled", false, 1},
		{"enabled", true, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := FileConfig{Path: dir, Name: "app", RotateOnClose: tt.rotateOnClose}

			out, err := newFileOutput(&cfg)
			if err != nil {
				t.Fatalf("newFileOutput() error = %v", err)
			}
			if _, err := out.Write([]byte("entry\n")); err != nil {
				t.Fatalf("Write() error = %v", err)
			}
			if err := out.Close(); err != nil {
				t.Fatalf("Close() error = %v", err)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("ReadDir error = %v", err)
			}
			if len(entries) != tt.wantFiles {
				t.Errorf("got %d files, want %d", len(entries), tt.wantFiles)
			}
		})
	}
}

func Test_consoleSyncer_SyncIsNoop(t *testing.T) {
	// 直接对 os.Stdout 调 Sync 在终端/管道上会失败；consoleSyncer 必须吞掉它
	if err := createConsoleSyncer(&ConsoleConfig{}).Sync(); err != nil {
		t.Errorf("stdout consoleSyncer.Sync() = %v, want nil", err)
	}
	if err := createConsoleSyncer(&ConsoleConfig{Stderr: true}).Sync(); err != nil {
		t.Errorf("stderr consoleSyncer.Sync() = %v, want nil", err)
	}
	if err := createConsoleSyncer(nil).Sync(); err != nil {
		t.Errorf("nil-config consoleSyncer.Sync() = %v, want nil", err)
	}
}

func Test_consoleSyncer_RoutesToCorrectStream(t *testing.T) {
	stdout, stderr := captureStdio(t, func() {
		if _, err := createConsoleSyncer(&ConsoleConfig{Stderr: false}).Write([]byte("to-stdout\n")); err != nil {
			t.Errorf("Write() error = %v", err)
		}
		if _, err := createConsoleSyncer(&ConsoleConfig{Stderr: true}).Write([]byte("to-stderr\n")); err != nil {
			t.Errorf("Write() error = %v", err)
		}
	})

	if !strings.Contains(stdout, "to-stdout") || strings.Contains(stdout, "to-stderr") {
		t.Errorf("stdout = %q", stdout)
	}
	if !strings.Contains(stderr, "to-stderr") || strings.Contains(stderr, "to-stdout") {
		t.Errorf("stderr = %q", stderr)
	}
}

func Test_createFileSyncer_NilConfig(t *testing.T) {
	if _, err := createFileSyncer(nil); !errors.Is(err, ErrEmptyPath) {
		t.Errorf("createFileSyncer(nil) = %v, want ErrEmptyPath", err)
	}
}

func Test_bufferedFileSyncer_WriteSyncClose(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultFileConfig()
	cfg.Path, cfg.Name = dir, "buf"

	syncer, err := createFileSyncer(&cfg)
	if err != nil {
		t.Fatalf("createFileSyncer() error = %v", err)
	}
	bfs, ok := syncer.(*bufferedFileSyncer)
	if !ok {
		t.Fatalf("got %T, want *bufferedFileSyncer", syncer)
	}

	if _, err := bfs.Write([]byte("buffered\n")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := bfs.Sync(); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if out := readLogFile(t, dir, "buf"); !strings.Contains(out, "buffered") {
		t.Errorf("Sync() did not flush the buffer, got %q", out)
	}

	if err := bfs.Rotate(); err != nil {
		t.Errorf("Rotate() error = %v", err)
	}
	if err := bfs.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
}
