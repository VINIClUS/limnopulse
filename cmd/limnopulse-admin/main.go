// Command limnopulse-admin runs the operator backfills by hand (ADR-020). No worker role runs
// them: each command is one bounded pass over explicit tenants, dry-run unless --apply.
//
//	limnopulse-admin backfill-schedule           --tenant=ID ... [--evaluation-time=RFC3339] [--apply]
//	limnopulse-admin backfill-active-alert-index --tenant=ID ... [--limit=N] [--apply]
//
// Exit codes: 0 success, 1 fatal, 78 configuration error.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	alertdynamo "github.com/VINIClUS/limnopulse/internal/alertevaluator/dynamo"
	"github.com/VINIClUS/limnopulse/internal/workercmd"
	"github.com/VINIClUS/limnopulse/internal/workerflag"
	"github.com/VINIClUS/limnopulse/internal/workerproc"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type dependencies struct {
	Output    io.Writer
	LookupEnv func(string) (string, bool)
	// LoadDynamo builds the client from the AWS loader; tests replace it.
	LoadDynamo func(ctx context.Context, load workercmd.AWSLoader, region, endpoint string) (alertdynamo.Client, error)
}

type commandResult struct {
	Result           string         `json:"result"`
	ExitCode         int            `json:"exit_code"`
	ScopeCompleted   bool           `json:"scope_completed"`
	RetryRecommended bool           `json:"retry_recommended"`
	ErrorCategories  map[string]int `json:"error_categories,omitempty"`
	Summary          any            `json:"summary,omitempty"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runMain(ctx, os.Args[1:], dependencies{Output: os.Stdout, LookupEnv: os.LookupEnv, LoadDynamo: loadDynamo})
	stop()
	os.Exit(code)
}

func runMain(ctx context.Context, args []string, deps dependencies) int {
	if len(args) == 0 {
		return workercmd.Fail(deps.Output, errUsage, "usage")
	}
	var run func(context.Context, []string, dependencies, workercmd.AWSLoader) int
	switch args[0] {
	case "backfill-schedule":
		run = backfillSchedule
	case "backfill-active-alert-index":
		run = backfillActiveAlertIndex
	default:
		return workercmd.Fail(deps.Output, errUsage, "usage")
	}
	load, _, err := workercmd.AWSLoaderFromEnv(deps.LookupEnv)
	if err != nil {
		return workercmd.Fail(deps.Output, err, "credentials")
	}
	return run(ctx, args[1:], deps, load)
}

// connect reads the table settings and builds the DynamoDB client. A non-zero code means the
// failure line is already written.
func connect(ctx context.Context, deps dependencies, load workercmd.AWSLoader) (alertdynamo.Client, string, int) {
	region := envOr(deps.LookupEnv, "AWS_REGION", "us-east-1")
	endpoint := envOr(deps.LookupEnv, "DYNAMODB_ENDPOINT_URL", "")
	table := envOr(deps.LookupEnv, "DYNAMODB_DOMAIN_TABLE", "LimnopulseDomain")
	for _, required := range []struct{ name, value string }{
		{"AWS_REGION", region}, {"DYNAMODB_DOMAIN_TABLE", table},
	} {
		if strings.TrimSpace(required.value) == "" {
			err := fmt.Errorf("%s must not be empty", required.name)
			return nil, "", workercmd.Fail(deps.Output, workerproc.Configuration(err), "configuration")
		}
	}
	client, err := deps.LoadDynamo(ctx, load, region, endpoint)
	if err != nil {
		return nil, "", workercmd.Fail(deps.Output, err, "aws_configuration")
	}
	return client, table, workerproc.ExitSuccess
}

func loadDynamo(ctx context.Context, load workercmd.AWSLoader, region, endpoint string) (alertdynamo.Client, error) {
	config, err := load(ctx, region, endpoint)
	if err != nil {
		return nil, err
	}
	return dynamodb.NewFromConfig(config), nil
}

type tenantFlag []string

func (tenants *tenantFlag) String() string { return "" }

func (tenants *tenantFlag) Set(raw string) error {
	*tenants = append(*tenants, raw)
	return nil
}

func resolveTenants(raw tenantFlag) ([]string, error) {
	tenants := make([]string, 0, len(raw))
	for _, value := range raw {
		tenantID := strings.TrimSpace(value)
		if tenantID == "" || strings.ContainsRune(tenantID, '\x00') {
			return nil, errors.New("--tenant is invalid")
		}
		if !slices.Contains(tenants, tenantID) {
			tenants = append(tenants, tenantID)
		}
	}
	if len(tenants) == 0 {
		return nil, errors.New("at least one --tenant is required")
	}
	return tenants, nil
}

var errUsage = workerproc.Configuration(errors.New(
	"expected a command: backfill-schedule or backfill-active-alert-index",
))

// parse parses a command's flags. A help request prints the usage through workercmd.Fail;
// a bad flag or a positional argument is a configuration error.
func parse(fs *flag.FlagSet, args []string) error {
	fs.SetOutput(io.Discard)
	if err := workerflag.Parse(fs, args); err != nil {
		return err
	}
	if len(fs.Args()) != 0 {
		return workerproc.Configuration(errors.New("positional arguments are not accepted"))
	}
	return nil
}

// bound is a flag's range check.
type bound struct {
	ok   bool
	flag string
}

func checkBounds(bounds ...bound) error {
	for _, check := range bounds {
		if !check.ok {
			return workerproc.Configuration(fmt.Errorf("--%s is out of range", check.flag))
		}
	}
	return nil
}

func envOr(lookup func(string) (string, bool), key, fallback string) string {
	if value, ok := lookup(key); ok {
		return value
	}
	return fallback
}
