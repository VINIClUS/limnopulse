package workermonitor

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/workerproc"
)

func kubernetesServer(t *testing.T, routes map[string]string) Kubernetes {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer service-token" {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		body, ok := routes[request.URL.Path]
		if !ok {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = writer.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return Kubernetes{Client: server.Client(), BaseURL: server.URL, Token: "service-token", Namespace: "limnopulse"}
}

func TestKubernetesReadsCronJobsAndDeployments(t *testing.T) {
	source := kubernetesServer(t, map[string]string{
		"/apis/batch/v1/namespaces/limnopulse/cronjobs/alert-evaluator":       `{"spec":{"suspend":false},"status":{"lastSuccessfulTime":"2026-11-01T12:00:00Z"}}`,
		"/apis/batch/v1/namespaces/limnopulse/jobs":                           `{"items":[]}`,
		"/apis/batch/v1/namespaces/limnopulse/cronjobs/notification-relay":    `{"spec":{"suspend":true},"status":{}}`,
		"/apis/apps/v1/namespaces/limnopulse/deployments/email-worker":        `{"spec":{"replicas":2},"status":{"availableReplicas":1}}`,
		"/apis/apps/v1/namespaces/limnopulse/deployments/telegram-worker":     `{"spec":{"replicas":0},"status":{}}`,
		"/apis/apps/v1/namespaces/limnopulse/deployments/ses-feedback-worker": `{"spec":{},"status":{}}`,
	})
	cases := []struct {
		kind, name string
		want       WorkloadState
	}{
		{KindCronJob, "alert-evaluator", WorkloadState{Found: true, DesiredReplicas: 1, LastSuccess: time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)}},
		{KindCronJob, "notification-relay", WorkloadState{Found: true, Suspended: true, DesiredReplicas: 1}},
		{KindDeployment, "email-worker", WorkloadState{Found: true, DesiredReplicas: 2, AvailableReplicas: 1}},
		{KindDeployment, "telegram-worker", WorkloadState{Found: true, DesiredReplicas: 0}},
		{KindDeployment, "ses-feedback-worker", WorkloadState{Found: true, DesiredReplicas: 1}},
		{KindCronJob, "worker-monitor", WorkloadState{}},
	}
	for _, tc := range cases {
		got, err := source.State(context.Background(), tc.kind, tc.name)
		if err != nil || !got.LastSuccess.Equal(tc.want.LastSuccess) {
			t.Fatalf("%s: %+v, %v", tc.name, got, err)
		}
		got.LastSuccess, tc.want.LastSuccess = time.Time{}, time.Time{}
		if got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestKubernetesReportsAPIFailuresAsRuntimeErrors(t *testing.T) {
	source := kubernetesServer(t, map[string]string{"/apis/batch/v1/namespaces/limnopulse/cronjobs/broken": `{`})
	source.Token = "wrong"
	if _, err := source.State(context.Background(), KindCronJob, "alert-evaluator"); err == nil || workerproc.IsConfiguration(err) {
		t.Fatalf("unauthorised: %v", err)
	}
	source.Token = "service-token"
	if _, err := source.State(context.Background(), KindCronJob, "broken"); err == nil {
		t.Fatal("malformed body accepted")
	}
	if _, err := source.State(context.Background(), "StatefulSet", "x"); err == nil {
		t.Fatal("unsupported kind accepted")
	}
}

func serviceAccount(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func lookup(values map[string]string) workerproc.LookupEnv {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func TestNewKubernetesReadsTheServiceAccountMount(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	certificate := server.Certificate()
	pemBytes := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
	dir := serviceAccount(t, map[string]string{"token": "abc\n", "namespace": "limnopulse\n", "ca.crt": pemBytes})
	source, err := NewKubernetes(lookup(map[string]string{"KUBERNETES_SERVICE_HOST": "10.43.0.1", "KUBERNETES_SERVICE_PORT": "443"}), dir)
	if err != nil {
		t.Fatal(err)
	}
	if source.BaseURL != "https://10.43.0.1:443" || source.Token != "abc" || source.Namespace != "limnopulse" {
		t.Fatalf("%+v", source)
	}
}

func TestNewKubernetesRejectsAnIncompleteEnvironmentAsConfiguration(t *testing.T) {
	complete := map[string]string{"KUBERNETES_SERVICE_HOST": "10.43.0.1", "KUBERNETES_SERVICE_PORT": "443"}
	dir := serviceAccount(t, map[string]string{"token": "abc", "namespace": "limnopulse", "ca.crt": "not a certificate"})
	cases := map[string]struct {
		env map[string]string
		dir string
	}{
		"no host":       {map[string]string{"KUBERNETES_SERVICE_PORT": "443"}, dir},
		"no mount":      {complete, t.TempDir()},
		"invalid certs": {complete, dir},
		"empty token":   {complete, serviceAccount(t, map[string]string{"token": " ", "namespace": "x", "ca.crt": ""})},
	}
	for name, tc := range cases {
		if _, err := NewKubernetes(lookup(tc.env), tc.dir); !workerproc.IsConfiguration(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func job(created, owner, condition string) string {
	return `{"metadata":{"creationTimestamp":"` + created + `","ownerReferences":[{"kind":"CronJob","name":"` + owner +
		`"}]},"status":{"conditions":[{"type":"` + condition + `","status":"True"}]}}`
}

func TestKubernetesReadsTheLatestFinishedRunOfTheCronJob(t *testing.T) {
	cases := []struct {
		name  string
		items []string
		want  RunOutcome
	}{
		{"no jobs", nil, RunUnknown},
		{"failure after success", []string{
			job("2026-11-01T12:00:00Z", "alert-evaluator", "Complete"),
			job("2026-11-01T12:01:00Z", "alert-evaluator", "Failed"),
		}, RunFailed},
		{"success after failure", []string{
			job("2026-11-01T12:01:00Z", "alert-evaluator", "Complete"),
			job("2026-11-01T12:00:00Z", "alert-evaluator", "Failed"),
		}, RunSucceeded},
		{"another cronjob's failure is ignored", []string{
			job("2026-11-01T12:00:00Z", "alert-evaluator", "Complete"),
			job("2026-11-01T12:01:00Z", "notification-relay", "Failed"),
		}, RunSucceeded},
		{"a running job is not a finished run", []string{
			job("2026-11-01T12:00:00Z", "alert-evaluator", "Complete"),
			`{"metadata":{"creationTimestamp":"2026-11-01T12:01:00Z","ownerReferences":[{"kind":"CronJob","name":"alert-evaluator"}]},"status":{}}`,
		}, RunSucceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := kubernetesServer(t, map[string]string{
				"/apis/batch/v1/namespaces/limnopulse/cronjobs/alert-evaluator": `{"spec":{"suspend":false},"status":{}}`,
				"/apis/batch/v1/namespaces/limnopulse/jobs":                     `{"items":[` + strings.Join(tc.items, ",") + `]}`,
			})
			got, err := source.State(context.Background(), KindCronJob, "alert-evaluator")
			if err != nil || got.LatestRun != tc.want {
				t.Fatalf("%+v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestKubernetesTreatsAMissingJobListAsNoRuns(t *testing.T) {
	source := kubernetesServer(t, map[string]string{
		"/apis/batch/v1/namespaces/limnopulse/cronjobs/alert-evaluator": `{"spec":{"suspend":false},"status":{}}`,
	})
	source.Token = "service-token"
	if _, err := source.State(context.Background(), KindCronJob, "alert-evaluator"); err != nil {
		t.Fatalf("a missing job list is no jobs, got %v", err)
	}
}
