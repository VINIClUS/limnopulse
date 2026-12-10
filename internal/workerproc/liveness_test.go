package workerproc

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func env(values map[string]string) LookupEnv {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func writeStamp(t *testing.T, markedAt time.Time, threshold time.Duration) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "role.liveness")
	if err := (&stamp{path: path, threshold: threshold}).write(markedAt); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestHealthcheckPassesOnAFreshStamp(t *testing.T) {
	now := time.Now()
	path := writeStamp(t, now.Add(-30*time.Second), 90*time.Second)
	if code := Healthcheck(path, &bytes.Buffer{}, func() time.Time { return now }); code != ExitSuccess {
		t.Fatalf("exit %d", code)
	}
}

func TestHealthcheckFailsOnAStaleStampUsingTheRecordedThreshold(t *testing.T) {
	now := time.Now()
	path := writeStamp(t, now.Add(-100*time.Second), 90*time.Second)
	var output bytes.Buffer
	if code := Healthcheck(path, &output, func() time.Time { return now }); code != ExitFailure {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(output.String(), "threshold 90 s") {
		t.Fatalf("output %q", output.String())
	}
}

func TestHealthcheckFailsWithoutAReadableStamp(t *testing.T) {
	dir := t.TempDir()
	unreadable := filepath.Join(dir, "bad.liveness")
	if err := os.WriteFile(unreadable, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{"missing": filepath.Join(dir, "none"), "unreadable": unreadable} {
		if code := Healthcheck(path, &bytes.Buffer{}, nil); code != ExitFailure {
			t.Errorf("%s: exit %d", name, code)
		}
	}
}

func TestHealthcheckArgumentIsRecognisedOnlyAlone(t *testing.T) {
	if !IsHealthcheck([]string{"healthcheck"}) || IsHealthcheck(nil) || IsHealthcheck([]string{"healthcheck", "--x"}) {
		t.Fatal("IsHealthcheck")
	}
}

func TestLivenessPathLivesInTheTempDirectory(t *testing.T) {
	t.Setenv("TMPDIR", "/tmp")
	if got := LivenessPath("email-worker"); got != "/tmp/limnopulse-email-worker.liveness" {
		t.Fatal(got)
	}
}

func TestConcurrentWritersNeverExposeAPartialStamp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "role.liveness")
	target := &stamp{path: path, threshold: time.Minute}
	if err := target.write(time.Now()); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var writers sync.WaitGroup
	for range 8 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for range 200 {
				if err := target.write(time.Now()); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	go func() {
		writers.Wait()
		close(done)
	}()
	for {
		select {
		case <-done:
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil || len(entries) != 1 {
				t.Fatalf("leftover files: %v, %v", entries, err)
			}
			return
		default:
			var output bytes.Buffer
			if code := Healthcheck(path, &output, time.Now); code != ExitSuccess {
				t.Fatalf("reader saw an unhealthy stamp: %s", output.String())
			}
		}
	}
}

func TestStampWriteFailureIsReported(t *testing.T) {
	target := &stamp{path: filepath.Join(t.TempDir(), "missing", "role.liveness"), threshold: time.Minute}
	if err := target.write(time.Now()); err == nil {
		t.Fatal("a stamp that cannot be written must return an error")
	}
}
