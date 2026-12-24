package config

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/workerflag"
)

func TestLoadAcceptsRelayFlagsAndRequiredEnvironment(t *testing.T) {
	environment := map[string]string{
		"AWS_REGION":                   "sa-east-1",
		"DYNAMODB_DOMAIN_TABLE":        "domain",
		"DYNAMODB_ENDPOINT_URL":        "http://dynamodb:8000",
		"APP_ENV":                      "prod",
		"LIMNOPULSE_WEB_URL":           "https://app.example.com",
		"NOVU_BASE_URL":                "https://eu.api.novu.co",
		"NOVU_SECRET_KEY":              " key ",
		"NOTIFICATION_HANDOFF_ENABLED": "false",
		"OTEL_EXPORTER_OTLP_ENDPOINT":  "http://otel:4318",
	}
	lookup := func(key string) (string, bool) {
		value, ok := environment[key]
		return value, ok
	}

	loaded, err := Load([]string{
		"--relay-time=2026-07-16T12:34:56.123456789-03:00",
		"--shard=2",
		"--shard-count=4",
		"--query-parallelism=3",
		"--work-parallelism=7",
		"--max-work=99",
		"--fanout-page-size=17",
	}, lookup)
	if err != nil {
		t.Fatal(err)
	}
	wantRelayTime := time.Date(2026, 7, 16, 15, 34, 56, 123456789, time.UTC)
	if loaded.RelayTime == nil || !loaded.RelayTime.Equal(wantRelayTime) {
		t.Fatalf("relay time = %#v, want %s", loaded.RelayTime, wantRelayTime)
	}
	if loaded.Shard != 2 || loaded.ShardCount != 4 || loaded.QueryParallelism != 3 ||
		loaded.WorkParallelism != 7 || loaded.MaxWork != 99 || loaded.FanoutPageSize != 17 {
		t.Fatalf("flags not loaded: %#v", loaded)
	}
	if loaded.AWSRegion != "sa-east-1" || loaded.DynamoDBTable != "domain" ||
		loaded.DynamoDBEndpoint != "http://dynamodb:8000" || loaded.OTLPEndpoint != "http://otel:4318" ||
		loaded.WebLinks.BaseURL != "https://app.example.com" || loaded.WebLinks.AllowInsecure || !loaded.Hosted() ||
		loaded.NovuBaseURL != "https://eu.api.novu.co" || loaded.NovuSecretKey != "key" || loaded.HandoffEnabled {
		t.Fatalf("environment not loaded: %#v", loaded)
	}
}

func TestBudgetsKeepTheProviderCallInsideTheLeaseAndTheRunInsideTheCronJob(t *testing.T) {
	const cronJobDeadline = 50 * time.Second
	loaded, err := Load(nil, requiredLookup())
	if err != nil {
		t.Fatal(err)
	}
	if loaded.LeaseTTL <= loaded.ItemTimeout+loaded.RequestTimeout+2*loaded.RecordTimeout {
		t.Errorf("the lease can expire during a provider call: %s", loaded.LeaseTTL)
	}
	if loaded.SoftDeadline+loaded.RequestTimeout+2*loaded.RecordTimeout > loaded.GlobalDeadline {
		t.Errorf("a call started at the soft deadline outlives the run")
	}
	if total := loaded.GlobalDeadline + 2*loaded.RecordTimeout + loaded.MetricPublishTimeout + loaded.OTLPFlushTimeout; total >= cronJobDeadline {
		t.Errorf("the run needs %s of %s", total, cronJobDeadline)
	}
	if notifications.AttemptSpacing <= loaded.LeaseTTL {
		t.Errorf("an attempt can repeat while its lease is alive")
	}
}

func TestHostedEnvironmentsNeedAnExplicitSwitchAndSecureEndpoints(t *testing.T) {
	hosted := map[string]string{
		"AWS_REGION": "sa-east-1", "DYNAMODB_DOMAIN_TABLE": "domain", "APP_ENV": "staging",
		"LIMNOPULSE_WEB_URL": "https://app.example.com", "NOVU_SECRET_KEY": "private-key",
		"NOTIFICATION_HANDOFF_ENABLED": "true",
	}
	load := func(changes map[string]string) (RunConfig, error) {
		return Load(nil, func(key string) (string, bool) {
			value, ok := changes[key]
			if !ok {
				value, ok = hosted[key]
			}
			return value, ok && value != "unset"
		})
	}
	if loaded, err := load(nil); err != nil || !loaded.HandoffEnabled || loaded.NovuBaseURL != DefaultNovuBaseURL {
		t.Fatalf("hosted = %#v, %v", loaded, err)
	}
	for name, changes := range map[string]map[string]string{
		"implicit switch":     {"NOTIFICATION_HANDOFF_ENABLED": "unset"},
		"unreadable switch":   {"NOTIFICATION_HANDOFF_ENABLED": "maybe"},
		"insecure provider":   {"NOVU_BASE_URL": "http://api.novu.co"},
		"provider with login": {"NOVU_BASE_URL": "https://user:private-key@api.novu.co"},
		"insecure links":      {"LIMNOPULSE_WEB_URL": "http://app.example.com"},
		"missing links":       {"LIMNOPULSE_WEB_URL": "unset"},
		"missing key":         {"NOVU_SECRET_KEY": "unset"},
		"unknown environment": {"APP_ENV": "production"},
	} {
		if _, err := load(changes); err == nil || strings.Contains(err.Error(), "private-key") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestLoadDefaultsOneShotLimitsAndAllowsClockCapturedRelayTime(t *testing.T) {
	loaded, err := Load(nil, requiredLookup())
	if err != nil {
		t.Fatal(err)
	}
	if loaded.RelayTime != nil || loaded.Shard != 0 || loaded.ShardCount != 1 ||
		loaded.QueryParallelism != 9 || loaded.WorkParallelism != 8 ||
		loaded.MaxWork != 250 || loaded.FanoutPageSize != 20 {
		t.Fatalf("defaults = %#v", loaded)
	}
}

func TestLoadAllowsCloudDynamoWithoutLocalEndpoint(t *testing.T) {
	values := map[string]string{
		"AWS_REGION": "sa-east-1", "DYNAMODB_DOMAIN_TABLE": "domain",
		"LIMNOPULSE_WEB_URL": "https://app.example.com", "NOVU_SECRET_KEY": "key",
	}
	loaded, err := Load(nil, func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.DynamoDBEndpoint != "" {
		t.Fatalf("cloud endpoints = %#v", loaded)
	}
}

func TestLoadRejectsMissingEnvironmentAndInvalidFlags(t *testing.T) {
	tests := []struct {
		name   string
		args   []string
		lookup LookupEnv
	}{
		{name: "missing environment", lookup: func(string) (string, bool) { return "", false }},
		{name: "blank environment", lookup: func(string) (string, bool) { return "  ", true }},
		{name: "bad relay time", args: []string{"--relay-time=tomorrow"}, lookup: requiredLookup()},
		{name: "negative shard", args: []string{"--shard=-1"}, lookup: requiredLookup()},
		{name: "shard outside count", args: []string{"--shard=1", "--shard-count=1"}, lookup: requiredLookup()},
		{name: "too many shards", args: []string{"--shard-count=65"}, lookup: requiredLookup()},
		{name: "zero query parallelism", args: []string{"--query-parallelism=0"}, lookup: requiredLookup()},
		{name: "zero work parallelism", args: []string{"--work-parallelism=0"}, lookup: requiredLookup()},
		{name: "zero max work", args: []string{"--max-work=0"}, lookup: requiredLookup()},
		{name: "zero page", args: []string{"--fanout-page-size=0"}, lookup: requiredLookup()},
		{name: "transaction overflow page", args: []string{"--fanout-page-size=100"}, lookup: requiredLookup()},
		{name: "positional argument", args: []string{"extra"}, lookup: requiredLookup()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Load(test.args, test.lookup)
			if err == nil {
				t.Fatal("Load() error = nil")
			}
			if strings.Contains(err.Error(), "private-key") {
				t.Fatalf("configuration error leaked the key: %v", err)
			}
		})
	}
}

func requiredLookup() LookupEnv {
	values := map[string]string{
		"AWS_REGION":            "us-east-1",
		"DYNAMODB_DOMAIN_TABLE": "domain",
		"DYNAMODB_ENDPOINT_URL": "http://dynamodb:8000",
		"LIMNOPULSE_WEB_URL":    "http://localhost:5173",
		"NOVU_SECRET_KEY":       "private-key",
	}
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func TestLoadNamesTheFlagThatFailed(t *testing.T) {
	for _, test := range []struct {
		args   []string
		prefix string
	}{
		{[]string{"--query-parallelism=0"}, "query-parallelism must be positive"},
		{[]string{"--work-parallelism=0"}, "work-parallelism must be positive"},
		{[]string{"--max-work=0"}, "max-work must be positive"},
		{[]string{"--shard-count=65"}, "--shard-count must be between 1 and 64"},
		{[]string{"--shard=1", "--shard-count=1"}, "--shard must be between 0 and --shard-count minus 1"},
	} {
		if _, err := Load(test.args, requiredLookup()); err == nil || !strings.HasPrefix(err.Error(), test.prefix) {
			t.Fatalf("Load(%v) error = %v, want %q", test.args, err, test.prefix)
		}
	}
}

func TestLoadAnswersHelpWithoutAnyEnvironment(t *testing.T) {
	var help *workerflag.Help
	_, err := Load([]string{"-h"}, func(string) (string, bool) { return "", false })
	if !errors.As(err, &help) || !strings.HasPrefix(help.Usage, "Usage of notification-relay:\n") ||
		!strings.Contains(help.Usage, "-max-work") {
		t.Fatalf("Load(-h) error = %v", err)
	}
}
