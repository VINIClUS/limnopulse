package config

import (
	"flag"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/workerflag"
)

const (
	GlobalDeadline       = 40 * time.Second
	SoftDeadline         = 32 * time.Second
	ItemTimeout          = 15 * time.Second
	RequestTimeout       = 5 * time.Second
	RecordTimeout        = 3 * time.Second
	LeaseTTL             = 30 * time.Second
	OTLPFlushTimeout     = 2 * time.Second
	MetricPublishTimeout = 3 * time.Second

	DefaultNovuBaseURL = "https://api.novu.co"
)

type LookupEnv func(string) (string, bool)

type RunConfig struct {
	RelayTime        *time.Time
	BudgetStartedAt  *time.Time
	Shard            int
	ShardCount       int
	QueryParallelism int
	WorkParallelism  int
	MaxWork          int
	FanoutPageSize   int

	GlobalDeadline       time.Duration
	SoftDeadline         time.Duration
	ItemTimeout          time.Duration
	RequestTimeout       time.Duration
	RecordTimeout        time.Duration
	LeaseTTL             time.Duration
	OTLPFlushTimeout     time.Duration
	MetricPublishTimeout time.Duration

	AWSRegion        string
	AppEnv           string
	DynamoDBTable    string
	DynamoDBEndpoint string
	OTLPEndpoint     string
	WebLinks         notifications.WebLinks
	HandoffEnabled   bool
	NovuBaseURL      string
	NovuSecretKey    string
}

func (config RunConfig) Hosted() bool {
	return config.AppEnv == "staging" || config.AppEnv == "prod"
}

func Load(args []string, lookup LookupEnv) (RunConfig, error) {
	config := RunConfig{
		ShardCount:           1,
		QueryParallelism:     4,
		WorkParallelism:      8,
		MaxWork:              250,
		FanoutPageSize:       20,
		GlobalDeadline:       GlobalDeadline,
		SoftDeadline:         SoftDeadline,
		ItemTimeout:          ItemTimeout,
		RequestTimeout:       RequestTimeout,
		RecordTimeout:        RecordTimeout,
		LeaseTTL:             LeaseTTL,
		OTLPFlushTimeout:     OTLPFlushTimeout,
		MetricPublishTimeout: MetricPublishTimeout,
		AppEnv:               "local",
		HandoffEnabled:       true,
		NovuBaseURL:          DefaultNovuBaseURL,
	}
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	var err error
	for key, target := range map[string]*string{
		"AWS_REGION":                  &config.AWSRegion,
		"APP_ENV":                     &config.AppEnv,
		"DYNAMODB_DOMAIN_TABLE":       &config.DynamoDBTable,
		"DYNAMODB_ENDPOINT_URL":       &config.DynamoDBEndpoint,
		"OTEL_EXPORTER_OTLP_ENDPOINT": &config.OTLPEndpoint,
		"LIMNOPULSE_WEB_URL":          &config.WebLinks.BaseURL,
		"NOVU_BASE_URL":               &config.NovuBaseURL,
		"NOVU_SECRET_KEY":             &config.NovuSecretKey,
	} {
		if value, ok := lookup(key); ok {
			*target = strings.TrimSpace(value)
		}
	}
	switchValue, switchExplicit := lookup("NOTIFICATION_HANDOFF_ENABLED")
	if switchExplicit {
		if config.HandoffEnabled, err = strconv.ParseBool(strings.TrimSpace(switchValue)); err != nil {
			return RunConfig{}, fmt.Errorf("NOTIFICATION_HANDOFF_ENABLED must be true or false")
		}
	}

	fs := flag.NewFlagSet("notification-relay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	relayTime := ""
	fs.StringVar(&relayTime, "relay-time", "", "logical RFC3339 relay time")
	fs.IntVar(&config.Shard, "shard", config.Shard, "logical shard number")
	fs.IntVar(&config.ShardCount, "shard-count", config.ShardCount, "logical shard count")
	fs.IntVar(&config.QueryParallelism, "query-parallelism", config.QueryParallelism, "parallel GSI queries")
	fs.IntVar(&config.WorkParallelism, "work-parallelism", config.WorkParallelism, "parallel relay work")
	fs.IntVar(&config.MaxWork, "max-work", config.MaxWork, "maximum work items per run")
	fs.IntVar(&config.FanoutPageSize, "fanout-page-size", config.FanoutPageSize, "fanout transaction page size")
	if err = workerflag.Parse(fs, args); err != nil {
		return RunConfig{}, err
	}
	if len(fs.Args()) != 0 {
		return RunConfig{}, fmt.Errorf("relay does not accept positional arguments")
	}
	// After the flags, so -h prints the usage without any environment.
	for _, required := range []struct {
		name  string
		value string
	}{
		{name: "AWS_REGION", value: config.AWSRegion},
		{name: "DYNAMODB_DOMAIN_TABLE", value: config.DynamoDBTable},
		{name: "LIMNOPULSE_WEB_URL", value: config.WebLinks.BaseURL},
		{name: "NOVU_BASE_URL", value: config.NovuBaseURL},
		{name: "NOVU_SECRET_KEY", value: config.NovuSecretKey},
	} {
		if required.value == "" {
			return RunConfig{}, fmt.Errorf("%s is required", required.name)
		}
	}
	if relayTime != "" {
		parsed, parseErr := time.Parse(time.RFC3339Nano, relayTime)
		if parseErr != nil {
			return RunConfig{}, fmt.Errorf("--relay-time: %w", parseErr)
		}
		parsed = parsed.UTC()
		config.RelayTime = &parsed
	}
	if _, err = notifications.OwnedRelayBuckets(config.Shard, config.ShardCount); err != nil {
		return RunConfig{}, err
	}
	for _, limit := range []struct {
		name  string
		value int
	}{
		{"query-parallelism", config.QueryParallelism}, {"work-parallelism", config.WorkParallelism},
		{"max-work", config.MaxWork},
	} {
		if limit.value < 1 {
			return RunConfig{}, fmt.Errorf("%s must be positive", limit.name)
		}
	}
	if config.FanoutPageSize < 1 || config.FanoutPageSize > 99 {
		return RunConfig{}, fmt.Errorf("fanout-page-size must be between 1 and 99")
	}
	if config.AppEnv != "local" && config.AppEnv != "test" &&
		config.AppEnv != "staging" && config.AppEnv != "prod" {
		return RunConfig{}, fmt.Errorf("APP_ENV must be local, test, staging or prod")
	}
	if config.Hosted() && !switchExplicit {
		return RunConfig{}, fmt.Errorf("NOTIFICATION_HANDOFF_ENABLED must be explicit in hosted environments")
	}
	config.WebLinks.AllowInsecure = !config.Hosted()
	if _, urlErr := notifications.BuildAlertEventURL(config.WebLinks, "tenant", "event"); urlErr != nil {
		return RunConfig{}, fmt.Errorf("LIMNOPULSE_WEB_URL is invalid")
	}
	if err := validateBaseURL(config.NovuBaseURL, config.Hosted()); err != nil {
		return RunConfig{}, err
	}
	return config, nil
}

func validateBaseURL(raw string, hosted bool) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && (hosted || parsed.Scheme != "http")) {
		return fmt.Errorf("NOVU_BASE_URL is invalid")
	}
	return nil
}
