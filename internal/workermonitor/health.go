package workermonitor

import (
	"fmt"
	"time"
)

type WorkloadState struct {
	Found             bool
	Suspended         bool
	DesiredReplicas   int
	AvailableReplicas int
	LastSuccess       time.Time
	LatestRun         RunOutcome
}

type RunOutcome int

const (
	RunUnknown RunOutcome = iota
	RunSucceeded
	RunFailed
)

type Report struct {
	Role    string `json:"role"`
	Enabled bool   `json:"enabled"`
	Healthy bool   `json:"healthy"`
	Reason  string `json:"reason"`
}

func Evaluate(table Table, states map[string]WorkloadState, now time.Time) []Report {
	roles := table.Monitored()
	reports := make([]Report, 0, len(roles))
	for _, role := range roles {
		state := states[role.Name]
		if role.Workload.Kind == KindDeployment {
			reports = append(reports, evaluateDeployment(role, state))
			continue
		}
		reports = append(reports, evaluateCronJob(role, table.UnitHealth, state, now))
	}
	return reports
}

func evaluateDeployment(role Role, state WorkloadState) Report {
	report := Report{Role: role.Name}
	if !state.Found {
		report.Reason = "deployment is not installed; nothing published"
		return report
	}
	if state.DesiredReplicas < 1 {
		report.Reason = "deployment has no replicas, not enabled; nothing published"
		return report
	}
	report.Enabled = true
	if state.AvailableReplicas >= 1 {
		report.Healthy = true
		report.Reason = fmt.Sprintf("%d of %d replicas available", state.AvailableReplicas, state.DesiredReplicas)
		return report
	}
	report.Reason = fmt.Sprintf("no replica available of %d desired", state.DesiredReplicas)
	return report
}

func evaluateCronJob(role Role, health UnitHealth, state WorkloadState, now time.Time) Report {
	report := Report{Role: role.Name}
	if !state.Found {
		report.Reason = "cronjob is not installed; nothing published"
		return report
	}
	if state.Suspended {
		report.Reason = "cronjob is suspended, not enabled; nothing published"
		return report
	}
	report.Enabled = true
	report.Healthy, report.Reason = cronJobHealth(role, health, state, now)
	return report
}

func cronJobHealth(role Role, health UnitHealth, state WorkloadState, now time.Time) (bool, string) {
	if role.Name == SelfRole {
		return true, "cronjob active; this run is the monitor's own"
	}
	if state.LatestRun == RunFailed {
		return false, "latest finished run failed"
	}
	if state.LastSuccess.IsZero() {
		return false, "no successful run yet"
	}
	stale := time.Duration(health.OneshotStaleAfterIntervals) * time.Duration(role.ScheduleSeconds) * time.Second
	age := now.Sub(state.LastSuccess)
	if age < 0 {
		return false, fmt.Sprintf("last success is %s ahead of the clock", (-age).Truncate(time.Second))
	}
	if age > stale {
		return false, fmt.Sprintf("last success %s ago; stale after %s", age.Truncate(time.Second), stale)
	}
	return true, fmt.Sprintf("last success %s ago", age.Truncate(time.Second))
}
