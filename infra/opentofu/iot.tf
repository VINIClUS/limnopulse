data "aws_caller_identity" "iot" {
  count = var.aws_iot ? 1 : 0
}

locals {
  iot_account_id          = try(data.aws_caller_identity.iot[0].account_id, "")
  iot_arn_prefix          = "arn:aws:iot:${var.aws_region}:${local.iot_account_id}"
  iot_telemetry_rule_name = "lp_${var.environment}_telemetry"
  iot_presence_rule_name  = "lp_${var.environment}_presence"
  iot_thing_arn           = "${local.iot_arn_prefix}:thing/lp-${var.environment}-di_*"
  iot_certificate_arn     = "${local.iot_arn_prefix}:cert/*"
}

resource "aws_sqs_queue" "provisioning_commands_dlq" {
  count = var.aws_iot ? 1 : 0

  name                      = "${var.project_name}-${var.environment}-provisioning-commands-dlq"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true

  tags = local.common_tags
}

resource "aws_sqs_queue" "provisioning_commands" {
  count = var.aws_iot ? 1 : 0

  name                       = "${var.project_name}-${var.environment}-provisioning-commands"
  visibility_timeout_seconds = 120
  message_retention_seconds  = 345600
  receive_wait_time_seconds  = 20
  max_message_size           = 262144
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.provisioning_commands_dlq[0].arn
    maxReceiveCount     = 8
  })

  tags = local.common_tags
}

resource "aws_sqs_queue_redrive_allow_policy" "provisioning_commands_dlq" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.provisioning_commands_dlq[0].id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.provisioning_commands[0].arn]
  })
}

resource "aws_sqs_queue" "device_connection_events_dlq" {
  count = var.aws_iot ? 1 : 0

  name                      = "${var.project_name}-${var.environment}-device-connection-events-dlq"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true

  tags = local.common_tags
}

resource "aws_sqs_queue" "device_connection_events" {
  count = var.aws_iot ? 1 : 0

  name                       = "${var.project_name}-${var.environment}-device-connection-events"
  visibility_timeout_seconds = 120
  message_retention_seconds  = 345600
  receive_wait_time_seconds  = 20
  max_message_size           = 262144
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.device_connection_events_dlq[0].arn
    maxReceiveCount     = 8
  })

  tags = local.common_tags
}

resource "aws_sqs_queue_redrive_allow_policy" "device_connection_events_dlq" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.device_connection_events_dlq[0].id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.device_connection_events[0].arn]
  })
}

resource "aws_sqs_queue" "iot_rule_errors" {
  count = var.aws_iot ? 1 : 0

  name                      = "${var.project_name}-${var.environment}-iot-rule-errors"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
  redrive_allow_policy = jsonencode({
    redrivePermission = "denyAll"
  })

  tags = local.common_tags
}

data "aws_iam_policy_document" "provisioning_commands_queue" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.provisioning_commands[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid       = "DenyEveryOtherSender"
    effect    = "Deny"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.provisioning_commands[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "ArnNotEquals"
      variable = "aws:PrincipalArn"
      values   = [aws_iam_user.api.arn]
    }
  }
}

resource "aws_sqs_queue_policy" "provisioning_commands" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.provisioning_commands[0].id
  policy    = data.aws_iam_policy_document.provisioning_commands_queue[0].json
}

data "aws_iam_policy_document" "provisioning_commands_dlq_queue" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.provisioning_commands_dlq[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_sqs_queue_policy" "provisioning_commands_dlq" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.provisioning_commands_dlq[0].id
  policy    = data.aws_iam_policy_document.provisioning_commands_dlq_queue[0].json
}

data "aws_iam_policy_document" "device_connection_events_queue" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.device_connection_events[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid       = "DenyEveryOtherSender"
    effect    = "Deny"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.device_connection_events[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "ArnNotEquals"
      variable = "aws:PrincipalArn"
      values   = [aws_iam_role.iot_rules[0].arn]
    }
  }
}

resource "aws_sqs_queue_policy" "device_connection_events" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.device_connection_events[0].id
  policy    = data.aws_iam_policy_document.device_connection_events_queue[0].json
}

data "aws_iam_policy_document" "device_connection_events_dlq_queue" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.device_connection_events_dlq[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_sqs_queue_policy" "device_connection_events_dlq" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.device_connection_events_dlq[0].id
  policy    = data.aws_iam_policy_document.device_connection_events_dlq_queue[0].json
}

data "aws_iam_policy_document" "iot_rule_errors_queue" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.iot_rule_errors[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid       = "DenyEveryOtherSender"
    effect    = "Deny"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.iot_rule_errors[0].arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "ArnNotEquals"
      variable = "aws:PrincipalArn"
      values   = [aws_iam_role.iot_rules[0].arn]
    }
  }
}

resource "aws_sqs_queue_policy" "iot_rule_errors" {
  count = var.aws_iot ? 1 : 0

  queue_url = aws_sqs_queue.iot_rule_errors[0].id
  policy    = data.aws_iam_policy_document.iot_rule_errors_queue[0].json
}

data "aws_iam_policy_document" "iot_rules_trust" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid     = "IotRulesOfThisEnvironment"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["iot.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.iot_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values = [
        "${local.iot_arn_prefix}:rule/${local.iot_telemetry_rule_name}",
        "${local.iot_arn_prefix}:rule/${local.iot_presence_rule_name}",
      ]
    }
  }
}

resource "aws_iam_role" "iot_rules" {
  count = var.aws_iot ? 1 : 0

  name               = "${var.project_name}-${var.environment}-iot-rules"
  assume_role_policy = data.aws_iam_policy_document.iot_rules_trust[0].json

  tags = local.common_tags
}

data "aws_iam_policy_document" "iot_rules" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid     = "SendToTheRuleQueues"
    effect  = "Allow"
    actions = ["sqs:SendMessage"]
    resources = [
      aws_sqs_queue.telemetry_ingress[0].arn,
      aws_sqs_queue.device_connection_events[0].arn,
      aws_sqs_queue.iot_rule_errors[0].arn,
    ]
  }
}

resource "aws_iam_policy" "iot_rules" {
  count = var.aws_iot ? 1 : 0

  name        = "${var.project_name}-${var.environment}-iot-rules"
  description = "Lets the AWS IoT rules send to their target and error queues only."
  policy      = data.aws_iam_policy_document.iot_rules[0].json

  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "iot_rules" {
  count = var.aws_iot ? 1 : 0

  role       = aws_iam_role.iot_rules[0].name
  policy_arn = aws_iam_policy.iot_rules[0].arn
}

resource "aws_iot_topic_rule" "telemetry" {
  count = var.aws_iot ? 1 : 0

  name        = local.iot_telemetry_rule_name
  description = "Device telemetry and health to the telemetry ingress queue as provider-ingress@1."
  enabled     = true
  sql         = "SELECT encode(*, 'base64') AS payload_b64, topic(3) AS device_integration_id, topic(4) AS stream, clientid() AS client_id, principal() AS principal_id, timestamp() AS received_at_ms, 'provider-ingress@1' AS schema FROM 'lp/v2/+/+' WHERE topic(4) = 'telemetry' OR topic(4) = 'health'"
  sql_version = "2016-03-23"

  sqs {
    queue_url  = aws_sqs_queue.telemetry_ingress[0].url
    role_arn   = aws_iam_role.iot_rules[0].arn
    use_base64 = false
  }

  error_action {
    sqs {
      queue_url  = aws_sqs_queue.iot_rule_errors[0].url
      role_arn   = aws_iam_role.iot_rules[0].arn
      use_base64 = false
    }
  }

  tags = local.common_tags

  lifecycle {
    precondition {
      condition     = var.telemetry_ingress
      error_message = "aws_iot needs the telemetry ingress queue enabled: the telemetry rule sends to it."
    }
  }
}

resource "aws_iot_topic_rule" "presence" {
  count = var.aws_iot ? 1 : 0

  name        = local.iot_presence_rule_name
  description = "Connected lifecycle events of this environment's things to the device connection events queue."
  enabled     = true
  sql         = "SELECT clientId AS client_id, principalIdentifier AS principal_id, eventType AS event_type, timestamp AS occurred_at_ms, sessionIdentifier AS session_id, 'connection-event@1' AS schema FROM '$aws/events/presence/connected/+' WHERE startswith(clientId, 'lp-${var.environment}-')"
  sql_version = "2016-03-23"

  sqs {
    queue_url  = aws_sqs_queue.device_connection_events[0].url
    role_arn   = aws_iam_role.iot_rules[0].arn
    use_base64 = false
  }

  error_action {
    sqs {
      queue_url  = aws_sqs_queue.iot_rule_errors[0].url
      role_arn   = aws_iam_role.iot_rules[0].arn
      use_base64 = false
    }
  }

  tags = local.common_tags
}

data "aws_iam_policy_document" "iot_logging_trust" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid     = "IotLoggingOfThisAccount"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["iot.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.iot_account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["${local.iot_arn_prefix}:*"]
    }
  }
}

resource "aws_iam_role" "iot_logging" {
  count = var.aws_iot ? 1 : 0

  name               = "${var.project_name}-${var.environment}-iot-logging"
  assume_role_policy = data.aws_iam_policy_document.iot_logging_trust[0].json

  tags = local.common_tags
}

data "aws_iam_policy_document" "iot_logging" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid    = "ManageTheIotLogGroup"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:PutMetricFilter",
      "logs:PutRetentionPolicy",
    ]
    resources = ["arn:aws:logs:${var.aws_region}:${local.iot_account_id}:log-group:AWSIotLogsV2"]
  }

  statement {
    sid    = "WriteTheIotLogStreams"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["arn:aws:logs:${var.aws_region}:${local.iot_account_id}:log-group:AWSIotLogsV2:log-stream:*"]
  }
}

resource "aws_iam_policy" "iot_logging" {
  count = var.aws_iot ? 1 : 0

  name        = "${var.project_name}-${var.environment}-iot-logging"
  description = "Lets AWS IoT write its WARN logs to the AWSIotLogsV2 log group."
  policy      = data.aws_iam_policy_document.iot_logging[0].json

  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "iot_logging" {
  count = var.aws_iot ? 1 : 0

  role       = aws_iam_role.iot_logging[0].name
  policy_arn = aws_iam_policy.iot_logging[0].arn
}

resource "aws_iot_logging_options" "this" {
  count = var.aws_iot ? 1 : 0

  default_log_level = "WARN"
  role_arn          = aws_iam_role.iot_logging[0].arn
  disable_all_logs  = false

  depends_on = [aws_iam_role_policy_attachment.iot_logging]
}

resource "aws_iot_policy" "device" {
  count = var.aws_iot ? 1 : 0

  name   = "${var.project_name}-${var.environment}-device"
  policy = replace(replace(file("${path.module}/policies/device-policy.json"), "REGION", var.aws_region), "ACCOUNT", local.iot_account_id)

  tags = local.common_tags
}

resource "aws_iam_user" "aws_iot_provisioning" {
  count = var.aws_iot ? 1 : 0

  name          = "${var.project_name}-${var.environment}-aws-iot-provisioning"
  force_destroy = true

  tags = local.common_tags
}

data "aws_iam_policy_document" "aws_iot_provisioning" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid    = "ManageTheEnvironmentThings"
    effect = "Allow"
    actions = [
      "iot:CreateThing",
      "iot:DeleteThing",
      "iot:ListThingPrincipals",
    ]
    resources = [local.iot_thing_arn]
  }

  statement {
    sid    = "CallsWithoutAResourceType"
    effect = "Allow"
    actions = [
      "iot:CreateCertificateFromCsr",
      "iot:ListAttachedPolicies",
      "iot:ListThings",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ManageTheDeviceCertificates"
    effect = "Allow"
    actions = [
      "iot:AttachPolicy",
      "iot:DeleteCertificate",
      "iot:DescribeCertificate",
      "iot:DetachPolicy",
      "iot:ListPrincipalThings",
      "iot:UpdateCertificate",
    ]
    resources = [local.iot_certificate_arn]
  }

  statement {
    sid    = "BindCertificatesToEnvironmentThings"
    effect = "Allow"
    actions = [
      "iot:AttachThingPrincipal",
      "iot:DetachThingPrincipal",
    ]
    resources = [local.iot_certificate_arn]

    condition {
      test     = "ArnLike"
      variable = "iot:thingArn"
      values   = [local.iot_thing_arn]
    }
  }

  statement {
    sid    = "ConsumeTheProvisioningQueues"
    effect = "Allow"
    actions = [
      "sqs:ChangeMessageVisibility",
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
      "sqs:ReceiveMessage",
    ]
    resources = [
      aws_sqs_queue.provisioning_commands[0].arn,
      aws_sqs_queue.device_connection_events[0].arn,
    ]
  }

  statement {
    sid    = "DomainTableItems"
    effect = "Allow"
    actions = [
      "dynamodb:ConditionCheckItem",
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:Query",
      "dynamodb:UpdateItem",
    ]
    resources = [aws_dynamodb_table.domain.arn]
  }

  statement {
    sid       = "AuditTablePutOnly"
    effect    = "Allow"
    actions   = ["dynamodb:PutItem"]
    resources = [aws_dynamodb_table.audit.arn]
  }
}

resource "aws_iam_policy" "aws_iot_provisioning" {
  count = var.aws_iot ? 1 : 0

  name        = "${var.project_name}-${var.environment}-aws-iot-provisioning"
  description = "Things, certificates and policy attachments of this environment, its two queues and the domain and audit rows."
  policy      = data.aws_iam_policy_document.aws_iot_provisioning[0].json

  tags = local.common_tags
}

resource "aws_iam_user_policy_attachment" "aws_iot_provisioning" {
  count = var.aws_iot ? 1 : 0

  user       = aws_iam_user.aws_iot_provisioning[0].name
  policy_arn = aws_iam_policy.aws_iot_provisioning[0].arn
}

data "aws_iam_policy_document" "aws_iot_provisioning_guardrails" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid    = "NeverMintKeysPoliciesOrThingUpdates"
    effect = "Deny"
    actions = [
      "iot:AttachPrincipalPolicy",
      "iot:CreateKeysAndCertificate",
      "iot:CreatePolicy",
      "iot:CreatePolicyVersion",
      "iot:SetDefaultPolicyVersion",
      "iot:UpdateThing",
    ]
    resources = ["*"]
  }

  statement {
    sid       = "NeverAttachPoliciesToThingGroups"
    effect    = "Deny"
    actions   = ["iot:AttachPolicy"]
    resources = ["${local.iot_arn_prefix}:thinggroup/*"]
  }
}

resource "aws_iam_policy" "aws_iot_provisioning_guardrails" {
  count = var.aws_iot ? 1 : 0

  name        = "${var.project_name}-${var.environment}-aws-iot-provisioning-guardrails"
  description = "Denies minting keys or policies, updating things and attaching policies to thing groups."
  policy      = data.aws_iam_policy_document.aws_iot_provisioning_guardrails[0].json

  tags = local.common_tags
}

resource "aws_iam_user_policy_attachment" "aws_iot_provisioning_guardrails" {
  count = var.aws_iot ? 1 : 0

  user       = aws_iam_user.aws_iot_provisioning[0].name
  policy_arn = aws_iam_policy.aws_iot_provisioning_guardrails[0].arn
}

data "aws_iam_policy_document" "api_provisioning_commands" {
  count = var.aws_iot ? 1 : 0

  statement {
    sid       = "SendProvisioningCommands"
    effect    = "Allow"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.provisioning_commands[0].arn]
  }
}

resource "aws_iam_policy" "api_provisioning_commands" {
  count = var.aws_iot ? 1 : 0

  name        = "${var.project_name}-${var.environment}-api-provisioning-commands"
  description = "Lets the API enqueue device provisioning commands."
  policy      = data.aws_iam_policy_document.api_provisioning_commands[0].json

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "provisioning_commands_age" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-provisioning-commands-age"
  alarm_description   = "The oldest provisioning command waits longer than the threshold; is the aws-iot-provisioning worker running?"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  dimensions          = { QueueName = aws_sqs_queue.provisioning_commands[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.worker_queue_age_alarm_threshold_seconds
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "provisioning_commands_depth" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-provisioning-commands-depth"
  alarm_description   = "More provisioning commands are visible than the threshold."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.provisioning_commands[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.worker_queue_depth_alarm_threshold
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "provisioning_commands_dlq" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-provisioning-commands-dlq"
  alarm_description   = "A provisioning command reached its dead-letter queue."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.provisioning_commands_dlq[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "device_connection_events_age" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-device-connection-events-age"
  alarm_description   = "The oldest device connection event waits longer than the threshold; is the aws-iot-provisioning worker running?"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  dimensions          = { QueueName = aws_sqs_queue.device_connection_events[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.worker_queue_age_alarm_threshold_seconds
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "device_connection_events_depth" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-device-connection-events-depth"
  alarm_description   = "More device connection events are visible than the threshold."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.device_connection_events[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.worker_queue_depth_alarm_threshold
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}

resource "aws_cloudwatch_metric_alarm" "device_connection_events_dlq" {
  count = var.aws_iot ? 1 : 0

  alarm_name          = "${var.project_name}-${var.environment}-device-connection-events-dlq"
  alarm_description   = "A device connection event reached its dead-letter queue."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.device_connection_events_dlq[0].name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])
  ok_actions          = concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])

  tags = local.common_tags
}
