variable "project_name" {
  description = "Short project name used in cloud resource names."
  type        = string
  default     = "limnopulse"
}

variable "environment" {
  description = "Deployment environment name for cloud resources."
  type        = string
  default     = "cloud"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{0,15}$", var.environment))
    error_message = "environment must match ^[a-z][a-z0-9]{0,15}$: it prefixes AWS IoT thing and rule names."
  }
}

variable "aws_region" {
  description = "AWS region for cloud resources."
  type        = string
  default     = "us-east-2"
}

variable "dynamodb_domain_table" {
  description = "DynamoDB single-table domain table name."
  type        = string
  default     = "LimnopulseDomain"
}

variable "dynamodb_audit_table" {
  description = "DynamoDB audit table name."
  type        = string
  default     = "LimnopulseAudit"
}

variable "cognito_user_pool_name" {
  description = "Cognito User Pool name for API users."
  type        = string
  default     = "limnopulse-users"
}

variable "cognito_client_name" {
  description = "Cognito User Pool app client name for the API/frontend."
  type        = string
  default     = "limnopulse-app"
}

variable "notification_jobs_queue_name" {
  description = "SQS queue name consumed by the notification email worker."
  type        = string
  default     = "limnopulse-notification-jobs"
}

variable "notification_jobs_dlq_name" {
  description = "Dead-letter queue name for notification jobs."
  type        = string
  default     = "limnopulse-notification-jobs-dlq"
}

variable "telegram_notification_jobs_queue_name" {
  description = "SQS queue name consumed only by the Telegram notification worker."
  type        = string
  default     = "limnopulse-telegram-notification-jobs"
}

variable "telegram_notification_jobs_dlq_name" {
  description = "Dead-letter queue name for Telegram notification jobs."
  type        = string
  default     = "limnopulse-telegram-notification-jobs-dlq"
}

variable "telegram_bot_token_secret_name" {
  description = "Secrets Manager container name for the Telegram bot token; the value is populated out of band."
  type        = string
  default     = "limnopulse/telegram/bot-token"
}

variable "telegram_webhook_secret_name" {
  description = "Secrets Manager container name for the Telegram webhook secret; the value is populated out of band."
  type        = string
  default     = "limnopulse/telegram/webhook-secret"
}

variable "ses_events_queue_name" {
  description = "SQS queue name consumed by the SES feedback worker."
  type        = string
  default     = "limnopulse-ses-events"
}

variable "ses_events_dlq_name" {
  description = "Dead-letter queue name for malformed or repeatedly failing SES feedback."
  type        = string
  default     = "limnopulse-ses-events-dlq"
}

variable "ses_events_routing_dlq_name" {
  description = "Dead-letter queue name for EventBridge-to-SQS routing failures."
  type        = string
  default     = "limnopulse-ses-events-routing-dlq"
}

variable "ses_configuration_set_name" {
  description = "SESv2 configuration set attached by the notification worker."
  type        = string
  default     = "limnopulse-notifications"
}

variable "ses_eventbridge_rule_name" {
  description = "EventBridge rule that routes SES feedback into SQS."
  type        = string
  default     = "limnopulse-ses-events"
}

variable "ses_from_address" {
  description = "Bare mailbox the notification worker sends from (no display name - e.g. alerts@example.com, not \"Limnopulse <alerts@example.com>\"). Scopes ses.tf's email_worker policy via ses:FromAddress, which SES compares against the parsed mailbox only. The runtime SES_FROM_EMAIL env var may still use the friendly-name form; that's set out of band and is not required to match this value verbatim, only to resolve to the same mailbox. Must be set to a real address before var.email_delivery = true is applied, or every send is denied - left as the empty default here since it's out of scope for the initial Fase 1 apply."
  type        = string
  default     = ""
}

variable "redis_url" {
  description = "Cloud Redis endpoint for application configuration. Provisioning is intentionally out of scope here."
  type        = string
  default     = ""
}

variable "influxdb_url" {
  description = "Cloud InfluxDB endpoint for application configuration. Provisioning is intentionally out of scope here."
  type        = string
  default     = ""
}

# Feature boundaries from docs/superpowers/specs/2026-08-29-limnopulse-production-deployment-design.md
# §16: "The current unconditional SES, EventBridge and Telegram resources
# must be made conditional before a real production plan." DynamoDB, Cognito
# and the core notification-jobs queue are load-bearing for every profile and
# stay unconditional; only the two delivery channels below are gated.
variable "email_delivery" {
  description = "Provision SES, its EventBridge feedback routing, and the ses_events SQS queues. False until the email channel is actually wired up (ops/vps and Fase 2 do not use it yet)."
  type        = bool
  default     = false
}

variable "telegram_delivery" {
  description = <<-EOT
    Provision the Telegram bot token secret, the outbound telegram-jobs SQS
    queue, and the Telegram worker's IAM policy — the Fase 2 async delivery
    path. Independent of var.telegram_webhook (see telegram.tf); a profile
    can run the inbound webhook without the outbound worker, or vice versa.
  EOT
  type        = bool
  default     = false
}

variable "telegram_webhook" {
  description = <<-EOT
    Provision the Telegram webhook secret and its reader IAM policy
    (telegram.tf). Independent of var.telegram_delivery. Both false (the
    default) is the zero-Telegram-resources profile from §16/§3 of the
    design spec, and is fully bootable in APP_ENV=prod:
    src/limnopulse_api/core/config.py's TELEGRAM_WEBHOOK_ENABLED (default
    true, set to false in that profile) independently gates both the
    inbound POST /webhooks/telegram route and the APP_ENV=prod requirement
    for TELEGRAM_WEBHOOK_SECRET_ARN. Set both this flag and
    TELEGRAM_WEBHOOK_ENABLED=true together when a real bot is wired up —
    see cloud.tfvars.example and .env.production.example.
  EOT
  type        = bool
  default     = false
}

variable "telemetry_ingress" {
  description = "Provision the P3 telemetry ingress queue, its DLQ, the dedicated telemetry_ingest worker user, the API/operator grants and the queue alarms (ingestion_queues.tf). False until the HTTPS ingress rollout runbook is followed."
  type        = bool
  default     = false
}

variable "telemetry_ingress_queue_name" {
  description = "SQS queue name for telemetry-ingress@1 envelopes (SQS_TELEMETRY_INGRESS_QUEUE_URL)."
  type        = string
  default     = "limnopulse-telemetry-ingress"
}

variable "telemetry_ingress_dlq_name" {
  description = "Dead-letter queue name for telemetry ingress messages (SQS_TELEMETRY_INGRESS_DLQ_URL)."
  type        = string
  default     = "limnopulse-telemetry-ingress-dlq"
}

variable "telemetry_ingress_age_alarm_threshold_seconds" {
  description = "ApproximateAgeOfOldestMessage alarm threshold for the telemetry ingress queue."
  type        = number
  default     = 300

  validation {
    condition     = var.telemetry_ingress_age_alarm_threshold_seconds > 0
    error_message = "telemetry_ingress_age_alarm_threshold_seconds must be greater than zero."
  }
}

variable "telemetry_ingress_depth_alarm_threshold" {
  description = "ApproximateNumberOfMessagesVisible alarm threshold for the telemetry ingress queue."
  type        = number
  default     = 1000

  validation {
    condition     = var.telemetry_ingress_depth_alarm_threshold > 0
    error_message = "telemetry_ingress_depth_alarm_threshold must be greater than zero."
  }
}

variable "telemetry_ingress_alarm_actions" {
  description = "Extra ARNs notified by the telemetry ingress age, depth and DLQ alarms, on top of the module's own alarm topic."
  type        = list(string)
  default     = []
}

variable "telemetry_ingress_alarm_email" {
  description = "On-call mailbox subscribed to the telemetry ingress alarm topic. Empty creates no subscription; set it only in the untracked tfvars, and confirm the subscription from the email AWS sends."
  type        = string
  default     = ""

  validation {
    condition     = var.telemetry_ingress_alarm_email == "" || can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.telemetry_ingress_alarm_email))
    error_message = "telemetry_ingress_alarm_email must be empty or a bare email address."
  }
}

# ADR-020 enable variables, one per unit role (ops/workers/roles.yaml `enable_variable`).
# Each turns on its role's alarm actions (worker_alarms.tf) and nothing else. Set one only
# after the role's unit runs and its unit-health alarm is OK; see README.md, "Worker roles".
variable "alert_evaluator_enabled" {
  description = "Turn on the alert-evaluator alarm actions. Set only after its timer runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "notification_relay_enabled" {
  description = "Turn on the notification-relay alarm actions. Set only after its timer runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "email_worker_enabled" {
  description = "Turn on the email-worker alarm actions. Needs email_delivery. Set only after its service runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "ses_feedback_worker_enabled" {
  description = "Turn on the ses-feedback-worker alarm actions. Needs email_delivery. Set only after its service runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "telegram_worker_enabled" {
  description = "Turn on the telegram-worker alarm actions. Needs telegram_delivery. Set only after its service runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "worker_monitor_enabled" {
  description = "Turn on the worker-monitor alarm actions. Set only after its timer runs and its unit-health alarm is OK."
  type        = bool
  default     = false
}

variable "worker_queue_age_alarm_threshold_seconds" {
  description = "ApproximateAgeOfOldestMessage alarm threshold for the email jobs, SES events and Telegram jobs queues."
  type        = number
  default     = 300

  validation {
    condition     = var.worker_queue_age_alarm_threshold_seconds > 0
    error_message = "worker_queue_age_alarm_threshold_seconds must be greater than zero."
  }
}

variable "worker_queue_depth_alarm_threshold" {
  description = "ApproximateNumberOfMessagesVisible alarm threshold for the email jobs, SES events and Telegram jobs queues."
  type        = number
  default     = 100

  validation {
    condition     = var.worker_queue_depth_alarm_threshold > 0
    error_message = "worker_queue_depth_alarm_threshold must be greater than zero."
  }
}

variable "worker_alarm_actions" {
  description = "Extra ARNs notified by the ADR-020 worker alarms, on top of the module's own worker alarm topic."
  type        = list(string)
  default     = []
}

variable "worker_alarm_email" {
  description = "On-call mailbox subscribed to the worker alarm topic. Empty creates no subscription; set it only in the untracked tfvars, and confirm the subscription from the email AWS sends."
  type        = string
  default     = ""

  validation {
    condition     = var.worker_alarm_email == "" || can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.worker_alarm_email))
    error_message = "worker_alarm_email must be empty or a bare email address."
  }
}

variable "limnopulse_admin_trusted_principal_arns" {
  description = "IAM user or role ARNs, ArnLike patterns allowed, that may assume the limnopulse-admin role (matched on aws:PrincipalArn). For a role session, including an IAM Identity Center one, give the role's ARN, never the session's. Empty trusts every principal in this account whose own policy allows sts:AssumeRole on the role; set it to the operators' principals in the untracked tfvars."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for arn in var.limnopulse_admin_trusted_principal_arns :
      can(regex("^arn:aws:iam::[0-9]{12}:(user|role)/\\S+$", arn))
    ])
    error_message = "limnopulse_admin_trusted_principal_arns must hold IAM user or role ARNs (arn:aws:iam::<account>:user/... or :role/...)."
  }
}

locals {
  # Owner=vinisantana matches the design spec's tagging contract (§ resource
  # tagging): every taggable resource carries Project/Environment/ManagedBy/
  # Owner. Applying it here in the shared local means every resource in this
  # module gets it, not just the ones touched in a given change.
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "opentofu"
    Owner       = "vinisantana"
  }
}

variable "aws_iot" {
  description = "Provision the AWS IoT device policy, telemetry and presence rules, the provisioning and connection-event queues, the rule errors queue and the aws-iot-provisioning worker user (iot.tf). Needs telemetry_ingress."
  type        = bool
  default     = false
}
