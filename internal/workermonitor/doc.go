// Package workermonitor publishes worker health. For every role whose workload is enabled
// it reads the CronJob or Deployment through the Kubernetes API and sends one
// Limnopulse/Workers UnitHealthy datum (1 or 0) to CloudWatch. It is one-shot: a CronJob
// runs it once per schedule interval, and it keeps no loop, sleep or state of its own.
//
// # Health rules
//
// A role publishes only when its CronJob is not suspended or its Deployment has replicas.
// A Deployment is healthy while at least one replica is available. A CronJob is healthy
// when its last successful run is at most oneshot_stale_after_intervals schedule intervals
// old. worker-monitor reports itself healthy while its CronJob is not suspended, because it
// is always mid-run when it looks.
//
// The role table is roles.yaml rendered as roles.json (scripts/workers/roles_json.py) and
// embedded in the binary. Its workload objects share the role's name.
//
// # What the alarms must tolerate
//
// The datum is stamped with the time of the run, so scheduling jitter can leave a
// one-minute period without a datapoint, which treat_missing_data = breaching counts as a
// breach. Each unit-health alarm therefore evaluates several periods with an M-of-N rule
// and sets no unit: data points carry Unit=None.
//
// The monitor's IAM principal needs only cloudwatch:PutMetricData, conditioned on
// cloudwatch:namespace = Limnopulse/Workers. Its service account needs get on cronjobs and
// deployments in its own namespace.
package workermonitor
