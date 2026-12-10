package workermonitor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/workerproc"
)

const (
	ServiceAccountDirectory = "/var/run/secrets/kubernetes.io/serviceaccount"
	maxResponseBytes        = 1 << 20
)

type Kubernetes struct {
	Client    *http.Client
	BaseURL   string
	Token     string
	Namespace string
}

func NewKubernetes(lookup workerproc.LookupEnv, directory string) (Kubernetes, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	host, _ := lookup("KUBERNETES_SERVICE_HOST")
	port, _ := lookup("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return Kubernetes{}, workerproc.Configuration(errors.New("KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set"))
	}
	token, err := readTrimmed(directory + "/token")
	if err != nil {
		return Kubernetes{}, err
	}
	namespace, err := readTrimmed(directory + "/namespace")
	if err != nil {
		return Kubernetes{}, err
	}
	authority, err := os.ReadFile(directory + "/ca.crt")
	if err != nil {
		return Kubernetes{}, workerproc.Configuration(errors.New("read service account ca.crt"))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(authority) {
		return Kubernetes{}, workerproc.Configuration(errors.New("service account ca.crt holds no certificate"))
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}
	return Kubernetes{
		Client:    &http.Client{Transport: transport, Timeout: 10 * time.Second},
		BaseURL:   "https://" + net.JoinHostPort(host, port),
		Token:     token,
		Namespace: namespace,
	}, nil
}

func readTrimmed(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", workerproc.Configuration(fmt.Errorf("read %s", path))
	}
	value := strings.TrimSpace(string(raw))
	if value == "" {
		return "", workerproc.Configuration(fmt.Errorf("%s is empty", path))
	}
	return value, nil
}

type object struct {
	Spec struct {
		Suspend  *bool `json:"suspend"`
		Replicas *int  `json:"replicas"`
	} `json:"spec"`
	Status struct {
		AvailableReplicas  int        `json:"availableReplicas"`
		LastSuccessfulTime *time.Time `json:"lastSuccessfulTime"`
	} `json:"status"`
}

func (source Kubernetes) get(ctx context.Context, path string, target any) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.BaseURL+path, nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("Authorization", "Bearer "+source.Token)
	request.Header.Set("Accept", "application/json")
	response, err := source.Client.Do(request)
	if err != nil {
		return false, fmt.Errorf("get %s: %w", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if response.StatusCode != http.StatusOK {
		return false, fmt.Errorf("get %s: status %d", path, response.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(target); err != nil {
		return false, fmt.Errorf("decode %s: %w", path, err)
	}
	return true, nil
}

type jobList struct {
	Items []struct {
		Metadata struct {
			CreationTimestamp time.Time `json:"creationTimestamp"`
			OwnerReferences   []struct {
				Kind string `json:"kind"`
				Name string `json:"name"`
			} `json:"ownerReferences"`
		} `json:"metadata"`
		Status struct {
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

func (list jobList) latestRun(cronJob string) RunOutcome {
	var newest time.Time
	outcome := RunUnknown
	for _, job := range list.Items {
		owned := false
		for _, owner := range job.Metadata.OwnerReferences {
			owned = owned || (owner.Kind == "CronJob" && owner.Name == cronJob)
		}
		if !owned || job.Metadata.CreationTimestamp.Before(newest) {
			continue
		}
		for _, condition := range job.Status.Conditions {
			if condition.Status != "True" {
				continue
			}
			switch condition.Type {
			case "Complete":
				newest, outcome = job.Metadata.CreationTimestamp, RunSucceeded
			case "Failed":
				newest, outcome = job.Metadata.CreationTimestamp, RunFailed
			}
		}
	}
	return outcome
}

func (source Kubernetes) State(ctx context.Context, kind, name string) (WorkloadState, error) {
	var path string
	switch kind {
	case KindCronJob:
		path = "/apis/batch/v1/namespaces/%s/cronjobs/%s"
	case KindDeployment:
		path = "/apis/apps/v1/namespaces/%s/deployments/%s"
	default:
		return WorkloadState{}, fmt.Errorf("unsupported workload kind %q", kind)
	}
	namespace := url.PathEscape(source.Namespace)
	var found object
	exists, err := source.get(ctx, fmt.Sprintf(path, namespace, url.PathEscape(name)), &found)
	if err != nil || !exists {
		return WorkloadState{}, err
	}
	state := WorkloadState{
		Found:             true,
		Suspended:         found.Spec.Suspend != nil && *found.Spec.Suspend,
		DesiredReplicas:   1,
		AvailableReplicas: found.Status.AvailableReplicas,
	}
	if found.Spec.Replicas != nil {
		state.DesiredReplicas = *found.Spec.Replicas
	}
	if found.Status.LastSuccessfulTime != nil {
		state.LastSuccess = *found.Status.LastSuccessfulTime
	}
	if kind == KindCronJob {
		var jobs jobList
		if _, err := source.get(ctx, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", namespace), &jobs); err != nil {
			return WorkloadState{}, err
		}
		state.LatestRun = jobs.latestRun(name)
	}
	return state, nil
}
