package workermonitor

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/VINIClUS/limnopulse/internal/workerproc"
)

func TestEmbeddedTableIsValid(t *testing.T) {
	table, err := EmbeddedTable()
	if err != nil {
		t.Fatal(err)
	}
	if table.UnitHealth.Namespace != "Limnopulse/Workers" || table.UnitHealth.Metric != "UnitHealthy" || table.UnitHealth.Dimension != "Role" {
		t.Fatalf("unit_health %+v", table.UnitHealth)
	}
	monitored := map[string]string{}
	for _, role := range table.Monitored() {
		monitored[role.Name] = role.Workload.Kind
	}
	want := map[string]string{
		"alert-evaluator": KindCronJob, "notification-relay": KindCronJob, "worker-monitor": KindCronJob,
	}
	if len(monitored) != len(want) {
		t.Fatalf("monitored %v", monitored)
	}
	for name, kind := range want {
		if monitored[name] != kind {
			t.Errorf("%s: %q, want %q", name, monitored[name], kind)
		}
	}
}

func tableWithDeployment(t *testing.T) Table {
	t.Helper()
	table, err := EmbeddedTable()
	if err != nil {
		t.Fatal(err)
	}
	table.Roles = append(table.Roles, Role{
		Name: "sample-consumer", Lifecycle: LifecycleContinuous, UnitHealth: UnitHealthKubernetes,
		Workload: Workload{Kind: KindDeployment},
	})
	if err := table.validate(); err != nil {
		t.Fatal(err)
	}
	return table
}

func mutatedTable(t *testing.T, mutate func(table map[string]any)) []byte {
	t.Helper()
	var table map[string]any
	if err := json.Unmarshal(embeddedTable, &table); err != nil {
		t.Fatal(err)
	}
	mutate(table)
	raw, err := json.Marshal(table)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func roleNamed(table map[string]any, name string) map[string]any {
	for _, role := range table["roles"].([]any) {
		if role.(map[string]any)["name"] == name {
			return role.(map[string]any)
		}
	}
	return nil
}

func TestParseTableRejectsAnInvalidTableAsConfiguration(t *testing.T) {
	cases := map[string]func(table map[string]any){
		"schema version": func(table map[string]any) { table["schema_version"] = 2 },
		"published when": func(table map[string]any) {
			table["unit_health"].(map[string]any)["published_when"] = "unit_file_enabled"
		},
		"stale intervals": func(table map[string]any) {
			table["unit_health"].(map[string]any)["oneshot_stale_after_intervals"] = 0
		},
		"no namespace":  func(table map[string]any) { table["unit_health"].(map[string]any)["namespace"] = "" },
		"bad health":    func(table map[string]any) { roleNamed(table, "notification-relay")["unit_health"] = "systemd" },
		"bad role name": func(table map[string]any) { roleNamed(table, "notification-relay")["name"] = "Notification Relay" },
		"deployment kind for a cronjob": func(table map[string]any) {
			roleNamed(table, "alert-evaluator")["workload"] = map[string]any{"kind": "Deployment"}
		},
		"cronjob kind for a deployment": func(table map[string]any) {
			roleNamed(table, "alert-evaluator")["lifecycle"] = LifecycleContinuous
		},
		"no schedule": func(table map[string]any) { roleNamed(table, "alert-evaluator")["schedule_seconds"] = 0 },
		"no monitor": func(table map[string]any) {
			roleNamed(table, "worker-monitor")["unit_health"] = "none"
		},
		"duplicate role": func(table map[string]any) {
			roles := table["roles"].([]any)
			table["roles"] = append(roles, roleNamed(table, "notification-relay"))
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseTable(mutatedTable(t, mutate))
			if !workerproc.IsConfiguration(err) {
				t.Fatalf("got %v", err)
			}
		})
	}
	if _, err := ParseTable([]byte("{")); !workerproc.IsConfiguration(err) || !strings.Contains(err.Error(), "decode") {
		t.Fatalf("got %v", err)
	}
}
