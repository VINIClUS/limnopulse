package workermonitor

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"

	"github.com/VINIClUS/limnopulse/internal/workerproc"
)

//go:embed roles.json
var embeddedTable []byte

const SelfRole = "worker-monitor"

const (
	LifecycleContinuous  = "continuous"
	LifecycleOneshot     = "oneshot"
	UnitHealthKubernetes = "kubernetes"
	UnitHealthNone       = "none"
	KindCronJob          = "CronJob"
	KindDeployment       = "Deployment"

	supportedSchemaVersion = 1
	publishedWhenEnabled   = "workload_enabled"
)

type Table struct {
	SchemaVersion int        `json:"schema_version"`
	UnitHealth    UnitHealth `json:"unit_health"`
	Roles         []Role     `json:"roles"`
}

type UnitHealth struct {
	Namespace                  string `json:"namespace"`
	Metric                     string `json:"metric"`
	Dimension                  string `json:"dimension"`
	OneshotStaleAfterIntervals int    `json:"oneshot_stale_after_intervals"`
	OneshotSuccessExitCodes    []int  `json:"oneshot_success_exit_codes"`
	PublishedWhen              string `json:"published_when"`
}

type Role struct {
	Name            string   `json:"name"`
	Lifecycle       string   `json:"lifecycle"`
	ScheduleSeconds int      `json:"schedule_seconds"`
	UnitHealth      string   `json:"unit_health"`
	Workload        Workload `json:"workload"`
}

type Workload struct {
	Kind string `json:"kind"`
}

var roleNamePattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

func EmbeddedTable() (Table, error) {
	return ParseTable(embeddedTable)
}

func ParseTable(raw []byte) (Table, error) {
	var table Table
	if err := json.Unmarshal(raw, &table); err != nil {
		return Table{}, workerproc.Configuration(fmt.Errorf("decode role table: %w", err))
	}
	if err := table.validate(); err != nil {
		return Table{}, workerproc.Configuration(fmt.Errorf("role table: %w", err))
	}
	return table, nil
}

func (table Table) Monitored() []Role {
	var roles []Role
	for _, role := range table.Roles {
		if role.UnitHealth == UnitHealthKubernetes {
			roles = append(roles, role)
		}
	}
	return roles
}

func (table Table) validate() error {
	if table.SchemaVersion != supportedSchemaVersion {
		return fmt.Errorf("schema_version %d is not %d", table.SchemaVersion, supportedSchemaVersion)
	}
	if err := table.UnitHealth.validate(); err != nil {
		return err
	}
	seen := make(map[string]bool, len(table.Roles))
	for _, role := range table.Roles {
		if err := role.validate(); err != nil {
			return err
		}
		if seen[role.Name] {
			return fmt.Errorf("role %s is listed twice", role.Name)
		}
		seen[role.Name] = true
	}
	for _, role := range table.Monitored() {
		if role.Name == SelfRole && role.Lifecycle == LifecycleOneshot {
			return nil
		}
	}
	return fmt.Errorf("role %s must be a one-shot role with kubernetes unit health", SelfRole)
}

func (health UnitHealth) validate() error {
	if health.Namespace == "" || health.Metric == "" || health.Dimension == "" {
		return errors.New("unit_health needs a namespace, a metric and a dimension")
	}
	if health.PublishedWhen != publishedWhenEnabled {
		return fmt.Errorf("unit_health published_when %q is not %q", health.PublishedWhen, publishedWhenEnabled)
	}
	if health.OneshotStaleAfterIntervals < 1 {
		return errors.New("unit_health oneshot_stale_after_intervals must be at least 1")
	}
	if len(health.OneshotSuccessExitCodes) == 0 {
		return errors.New("unit_health oneshot_success_exit_codes is empty")
	}
	for _, code := range health.OneshotSuccessExitCodes {
		if code < 0 || code > 255 {
			return fmt.Errorf("unit_health exit code %d is not 0-255", code)
		}
	}
	return nil
}

func (role Role) validate() error {
	if !roleNamePattern.MatchString(role.Name) {
		return fmt.Errorf("invalid role name %q", role.Name)
	}
	switch role.UnitHealth {
	case UnitHealthNone:
		return nil
	case UnitHealthKubernetes:
	default:
		return fmt.Errorf("role %s: unit_health %q is not %s or %s", role.Name, role.UnitHealth, UnitHealthKubernetes, UnitHealthNone)
	}
	switch role.Lifecycle {
	case LifecycleContinuous:
		if role.Workload.Kind != KindDeployment {
			return fmt.Errorf("role %s: a continuous role is a %s, not %q", role.Name, KindDeployment, role.Workload.Kind)
		}
	case LifecycleOneshot:
		if role.Workload.Kind != KindCronJob {
			return fmt.Errorf("role %s: a one-shot role is a %s, not %q", role.Name, KindCronJob, role.Workload.Kind)
		}
		if role.ScheduleSeconds < 1 {
			return fmt.Errorf("role %s: schedule_seconds must be at least 1", role.Name)
		}
	default:
		return fmt.Errorf("role %s: lifecycle %q has no workload health", role.Name, role.Lifecycle)
	}
	return nil
}
