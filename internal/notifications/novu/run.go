package novu

import "github.com/VINIClUS/limnopulse/internal/notifications"

type job struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

func channelStatuses(jobs []job) []string {
	statuses := make([]string, 0, len(jobs))
	for _, job := range jobs {
		if job.Type != "trigger" {
			statuses = append(statuses, job.Status)
		}
	}
	return statuses
}

func summarizeRun(statuses []string) notifications.Run {
	reached, failed := false, 0
	for _, status := range statuses {
		switch status {
		case "completed", "skipped":
			reached = true
		case "failed":
			failed++
		case "canceled":
		default:
			return notifications.Run{Outcome: notifications.RunOutcomeProcessing}
		}
	}
	switch {
	case len(statuses) == 0:
		return notifications.Run{Outcome: notifications.RunOutcomeProcessing}
	case reached:
		return notifications.Run{Outcome: notifications.RunOutcomeConfirmed, FailedSteps: failed}
	default:
		return notifications.Run{Outcome: notifications.RunOutcomeFailed, FailedSteps: failed}
	}
}

func combineRuns(runs []notifications.Run) notifications.Run {
	precedence := map[notifications.RunOutcome]int{
		notifications.RunOutcomeFailed: 0, notifications.RunOutcomeProcessing: 1, notifications.RunOutcomeConfirmed: 2,
	}
	best := runs[0]
	for _, run := range runs[1:] {
		if precedence[run.Outcome] > precedence[best.Outcome] {
			best = run
		}
	}
	return best
}
