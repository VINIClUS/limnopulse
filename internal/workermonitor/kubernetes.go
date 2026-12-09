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
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		source.BaseURL+fmt.Sprintf(path, url.PathEscape(source.Namespace), url.PathEscape(name)), nil)
	if err != nil {
		return WorkloadState{}, err
	}
	request.Header.Set("Authorization", "Bearer "+source.Token)
	request.Header.Set("Accept", "application/json")
	response, err := source.Client.Do(request)
	if err != nil {
		return WorkloadState{}, fmt.Errorf("get %s %s: %w", kind, name, err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return WorkloadState{}, nil
	}
	if response.StatusCode != http.StatusOK {
		return WorkloadState{}, fmt.Errorf("get %s %s: status %d", kind, name, response.StatusCode)
	}
	var found object
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(&found); err != nil {
		return WorkloadState{}, fmt.Errorf("decode %s %s: %w", kind, name, err)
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
	return state, nil
}
