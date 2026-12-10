package workerproc

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const HealthcheckArgument = "healthcheck"

func LivenessPath(role string) string {
	return filepath.Join(os.TempDir(), "limnopulse-"+role+".liveness")
}

func IsHealthcheck(args []string) bool {
	return len(args) == 1 && args[0] == HealthcheckArgument
}

type stampBody struct {
	MarkedAt         float64 `json:"marked_at"`
	StallAfterSecond float64 `json:"stall_after_seconds"`
}

type stamp struct {
	mutex     sync.Mutex
	path      string
	threshold time.Duration
}

func (target *stamp) write(at time.Time) error {
	body, err := json.Marshal(stampBody{
		MarkedAt:         float64(at.UnixNano()) / float64(time.Second),
		StallAfterSecond: target.threshold.Seconds(),
	})
	if err != nil {
		return err
	}
	target.mutex.Lock()
	defer target.mutex.Unlock()
	file, err := os.CreateTemp(filepath.Dir(target.path), filepath.Base(target.path)+".*.tmp")
	if err != nil {
		return err
	}
	temporary := file.Name()
	_, writeErr := file.Write(body)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, target.path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	return nil
}

func Healthcheck(path string, output io.Writer, now func() time.Time) int {
	if now == nil {
		now = time.Now
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return unhealthy(output, errors.New("no liveness stamp"))
	}
	var body stampBody
	if err := json.Unmarshal(raw, &body); err != nil || body.StallAfterSecond <= 0 {
		return unhealthy(output, errors.New("unreadable liveness stamp"))
	}
	age := float64(now().UnixNano())/float64(time.Second) - body.MarkedAt
	if math.IsNaN(age) || age > body.StallAfterSecond {
		return unhealthy(output, fmt.Errorf("last liveness mark %.0f s ago, threshold %.0f s", age, body.StallAfterSecond))
	}
	return ExitSuccess
}

func unhealthy(output io.Writer, reason error) int {
	_, _ = fmt.Fprintf(output, "worker unhealthy: %v\n", reason)
	return ExitFailure
}
