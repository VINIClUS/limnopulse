output "aws_region" {
  description = "AWS_REGION"
  value       = var.aws_region
}

output "cognito_user_pool_id" {
  description = "COGNITO_USER_POOL_ID"
  value       = aws_cognito_user_pool.main.id
}

output "cognito_client_id" {
  description = "COGNITO_CLIENT_ID"
  value       = aws_cognito_user_pool_client.api.id
}

output "cognito_issuer" {
  description = "COGNITO_ISSUER"
  value       = "https://cognito-idp.${var.aws_region}.amazonaws.com/${aws_cognito_user_pool.main.id}"
}

output "dynamodb_domain_table" {
  description = "DYNAMODB_DOMAIN_TABLE"
  value       = aws_dynamodb_table.domain.name
}

output "dynamodb_audit_table" {
  description = "DYNAMODB_AUDIT_TABLE"
  value       = aws_dynamodb_table.audit.name
}

output "notification_jobs_queue_url" {
  description = "SQS_NOTIFICATION_JOBS_URL"
  value       = aws_sqs_queue.notification_jobs.id
}

output "notification_jobs_queue_arn" {
  description = "Notification jobs queue ARN."
  value       = aws_sqs_queue.notification_jobs.arn
}

output "notification_jobs_dlq_url" {
  description = "Notification jobs dead-letter queue URL."
  value       = aws_sqs_queue.notification_jobs_dlq.id
}

# Null when var.telegram_delivery = false (see variables.tf and telegram.tf).
output "telegram_notification_jobs_queue_url" {
  description = "SQS_TELEGRAM_JOBS_URL"
  value       = try(aws_sqs_queue.telegram_notification_jobs[0].id, null)
}

output "telegram_notification_jobs_queue_arn" {
  description = "Telegram notification jobs queue ARN."
  value       = try(aws_sqs_queue.telegram_notification_jobs[0].arn, null)
}

output "telegram_notification_jobs_dlq_url" {
  description = "Telegram notification jobs dead-letter queue URL."
  value       = try(aws_sqs_queue.telegram_notification_jobs_dlq[0].id, null)
}

output "telegram_bot_token_secret_arn" {
  description = "TELEGRAM_BOT_TOKEN_SECRET_ARN"
  value       = try(aws_secretsmanager_secret.telegram_bot_token[0].arn, null)
}

output "telegram_worker_policy_arn" {
  description = "IAM policy ARN to attach to the Telegram worker runtime role."
  value       = try(aws_iam_policy.telegram_worker[0].arn, null)
}

# Null when var.telegram_webhook = false (see variables.tf and telegram.tf).
# Only required when TELEGRAM_WEBHOOK_ENABLED=true (core/config.py).
output "telegram_webhook_secret_arn" {
  description = "TELEGRAM_WEBHOOK_SECRET_ARN"
  value       = try(aws_secretsmanager_secret.telegram_webhook_secret[0].arn, null)
}

output "telegram_webhook_secret_reader_policy_arn" {
  description = "IAM policy ARN to attach to the FastAPI runtime role."
  value       = try(aws_iam_policy.telegram_webhook_secret_reader[0].arn, null)
}

# Null when var.email_delivery = false (see variables.tf and ses.tf).
output "ses_events_queue_url" {
  description = "SQS_SES_EVENTS_URL"
  value       = try(aws_sqs_queue.ses_events[0].id, null)
}

output "ses_events_queue_arn" {
  description = "SES feedback queue ARN."
  value       = try(aws_sqs_queue.ses_events[0].arn, null)
}

output "ses_events_dlq_url" {
  description = "SES feedback dead-letter queue URL."
  value       = try(aws_sqs_queue.ses_events_dlq[0].id, null)
}

output "ses_events_routing_dlq_url" {
  description = "EventBridge SES routing dead-letter queue URL."
  value       = try(aws_sqs_queue.ses_events_routing_dlq[0].id, null)
}

output "ses_configuration_set_name" {
  description = "SES_CONFIGURATION_SET_NAME"
  value       = try(aws_sesv2_configuration_set.notifications[0].configuration_set_name, null)
}

output "redis_url" {
  description = "Cloud Redis endpoint placeholder only. Mark or split sensitive values before real credentials are introduced."
  value       = var.redis_url
}

output "influxdb_url" {
  description = "Cloud InfluxDB endpoint placeholder only. Mark or split sensitive values before real credentials are introduced."
  value       = var.influxdb_url
}

# IAM user names only — never a secret. Access keys are created out of
# band (see iam_runtime.tf) with `aws iam create-access-key --user-name
# <this value>` and pasted directly into the VPS/.env and LXC env.
output "api_iam_user_name" {
  description = "IAM user name to generate the API runtime's access key for."
  value       = aws_iam_user.api.name
}

output "workers_iam_user_name" {
  description = "IAM user name to generate the workers runtime's access key for."
  value       = aws_iam_user.workers.name
}

output "telemetry_ingress_queue_url" {
  description = "SQS_TELEMETRY_INGRESS_QUEUE_URL"
  value       = try(aws_sqs_queue.telemetry_ingress[0].id, null)
}

output "telemetry_ingress_dlq_url" {
  description = "SQS_TELEMETRY_INGRESS_DLQ_URL"
  value       = try(aws_sqs_queue.telemetry_ingress_dlq[0].id, null)
}

output "telemetry_ingest_iam_user_name" {
  description = "IAM user for the telemetry ingest worker; create its access key out of band."
  value       = try(aws_iam_user.telemetry_ingest[0].name, null)
}

output "ingress_iam_user_name" {
  description = "IAM user of the ingress service; create its access key out of band."
  value       = try(aws_iam_user.ingress[0].name, null)
}

output "telemetry_ingress_alarm_topic_arn" {
  description = "SNS topic the telemetry ingress alarms publish to."
  value       = try(aws_sns_topic.telemetry_ingress_alarms[0].arn, null)
}

# ADR-020 per-role principals (workers.tf). IAM user names only, never a secret: an operator
# creates a role's access key out of band when enabling it (README.md, "Worker roles"). Null
# when the principal's delivery flag is off.
output "alert_evaluator_iam_user_name" {
  description = "IAM user for the alert-evaluator unit; create its access key out of band."
  value       = aws_iam_user.alert_evaluator.name
}

output "notification_relay_iam_user_name" {
  description = "IAM user for the notification-relay unit; create its access key out of band."
  value       = aws_iam_user.notification_relay.name
}

output "email_worker_iam_user_name" {
  description = "IAM user for the email-worker unit; create its access key out of band."
  value       = try(aws_iam_user.email_worker[0].name, null)
}

output "ses_feedback_worker_iam_user_name" {
  description = "IAM user for the ses-feedback-worker unit; create its access key out of band."
  value       = try(aws_iam_user.ses_feedback_worker[0].name, null)
}

output "telegram_worker_iam_user_name" {
  description = "IAM user for the telegram-worker unit; create its access key out of band."
  value       = try(aws_iam_user.telegram_worker[0].name, null)
}

output "worker_monitor_iam_user_name" {
  description = "IAM user for the worker-monitor unit; create its access key out of band."
  value       = aws_iam_user.worker_monitor.name
}

output "limnopulse_admin_role_arn" {
  description = "Role an operator assumes for one limnopulse-admin backfill run."
  value       = aws_iam_role.limnopulse_admin.arn
}

output "worker_alarm_topic_arn" {
  description = "SNS topic the ADR-020 worker alarms publish to."
  value       = aws_sns_topic.worker_alarms.arn
}

output "provisioning_commands_queue_url" {
  description = "PROVISIONING_COMMANDS_QUEUE_URL"
  value       = try(aws_sqs_queue.provisioning_commands[0].url, null)
}

output "provisioning_commands_dlq_url" {
  description = "Dead-letter queue of the provisioning commands; null unless aws_iot."
  value       = try(aws_sqs_queue.provisioning_commands_dlq[0].url, null)
}

output "device_connection_events_queue_url" {
  description = "DEVICE_CONNECTION_EVENTS_QUEUE_URL"
  value       = try(aws_sqs_queue.device_connection_events[0].url, null)
}

output "device_connection_events_dlq_url" {
  description = "Dead-letter queue of the device connection events; null unless aws_iot."
  value       = try(aws_sqs_queue.device_connection_events_dlq[0].url, null)
}

output "iot_rule_errors_queue_url" {
  description = "Queue the AWS IoT rules send failed actions to; null unless aws_iot."
  value       = try(aws_sqs_queue.iot_rule_errors[0].url, null)
}

output "aws_iot_provisioning_iam_user_name" {
  description = "IAM user of the aws-iot-provisioning worker; create its access key out of band."
  value       = try(aws_iam_user.aws_iot_provisioning[0].name, null)
}

output "aws_iot_device_policy_name" {
  description = "AWS IoT policy the provisioning worker attaches to every device certificate."
  value       = try(aws_iot_policy.device[0].name, null)
}

output "aws_account_id" {
  description = "AWS_ACCOUNT_ID"
  value       = try(data.aws_caller_identity.iot[0].account_id, null)
}

output "external_secrets_runtime_iam_user_name" {
  description = "IAM user the runtime External Secrets store reads SSM parameters with, never build or bootstrap ones; create its access key out of band."
  value       = aws_iam_user.external_secrets_runtime.name
}

output "external_secrets_delivery_iam_user_name" {
  description = "IAM user the delivery External Secrets store reads the build SSM parameters with; create its access key out of band."
  value       = aws_iam_user.external_secrets_delivery.name
}

output "image_signing_kms_key_arn" {
  description = "Asymmetric KMS key cosign signs the Limnopulse images with."
  value       = aws_kms_key.image_signing.arn
}

output "image_signing_kms_alias_name" {
  description = "Alias of the image signing key; cosign addresses it as awskms:///<alias>."
  value       = aws_kms_alias.image_signing.name
}

output "image_signer_iam_user_name" {
  description = "IAM user the image pipeline signs with; create its access key out of band."
  value       = aws_iam_user.image_signer.name
}
