data "aws_caller_identity" "delivery" {}

locals {
  runtime_workloads = [
    "api",
    "ingress",
    "telemetry-ingest",
    "aws-iot-provisioning",
    "influxdb",
    "alert-evaluator",
    "notification-relay",
    "email-worker",
    "ses-feedback-worker",
    "telegram-worker",
    "worker-monitor",
  ]
  ssm_parameter_prefix = "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}"
}

data "aws_iam_policy_document" "external_secrets_runtime" {
  statement {
    sid    = "ReadWorkloadParameters"
    effect = "Allow"
    actions = [
      "ssm:GetParameter",
      "ssm:GetParameters",
      "ssm:GetParametersByPath",
      "ssm:DescribeParameters",
    ]
    resources = flatten([
      for workload in local.runtime_workloads : [
        "${local.ssm_parameter_prefix}/${workload}",
        "${local.ssm_parameter_prefix}/${workload}/*",
      ]
    ])
  }

  statement {
    sid     = "DenyDeliveryBootstrapAndParentParameters"
    effect  = "Deny"
    actions = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [
      local.ssm_parameter_prefix,
      "${local.ssm_parameter_prefix}/",
      "${local.ssm_parameter_prefix}/build",
      "${local.ssm_parameter_prefix}/build/*",
      "${local.ssm_parameter_prefix}/bootstrap",
      "${local.ssm_parameter_prefix}/bootstrap/*",
    ]
  }

  statement {
    sid       = "DecryptParametersWithTheSsmDefaultKey"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["ssm.${var.aws_region}.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "external_secrets_delivery" {
  statement {
    sid    = "ReadBuildParameters"
    effect = "Allow"
    actions = [
      "ssm:GetParameter",
      "ssm:GetParameters",
      "ssm:GetParametersByPath",
      "ssm:DescribeParameters",
    ]
    resources = [
      "${local.ssm_parameter_prefix}/build",
      "${local.ssm_parameter_prefix}/build/*",
    ]
  }

  statement {
    sid       = "DecryptParametersWithTheSsmDefaultKey"
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["ssm.${var.aws_region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_user" "external_secrets_runtime" {
  name          = "${var.project_name}-${var.environment}-external-secrets-runtime"
  force_destroy = true

  tags = local.common_tags
}

resource "aws_iam_policy" "external_secrets_runtime" {
  name   = "${var.project_name}-${var.environment}-external-secrets-runtime"
  policy = data.aws_iam_policy_document.external_secrets_runtime.json
  tags   = local.common_tags
}

resource "aws_iam_user_policy_attachment" "external_secrets_runtime" {
  user       = aws_iam_user.external_secrets_runtime.name
  policy_arn = aws_iam_policy.external_secrets_runtime.arn
}

resource "aws_iam_user" "external_secrets_delivery" {
  name          = "${var.project_name}-${var.environment}-external-secrets-delivery"
  force_destroy = true

  tags = local.common_tags
}

resource "aws_iam_user_policy" "external_secrets_delivery" {
  name   = "${var.project_name}-${var.environment}-external-secrets-delivery"
  user   = aws_iam_user.external_secrets_delivery.name
  policy = data.aws_iam_policy_document.external_secrets_delivery.json
}

resource "aws_kms_key" "image_signing" {
  description              = "Cosign signing key for ${var.project_name} ${var.environment} images"
  key_usage                = "SIGN_VERIFY"
  customer_master_key_spec = "ECC_NIST_P256"
  deletion_window_in_days  = 30

  tags = local.common_tags
}

resource "aws_kms_alias" "image_signing" {
  name          = "alias/${var.project_name}-${var.environment}-image-signing"
  target_key_id = aws_kms_key.image_signing.key_id
}

data "aws_iam_policy_document" "image_signer" {
  statement {
    sid       = "SignWithTheImageSigningKey"
    effect    = "Allow"
    actions   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
    resources = [aws_kms_key.image_signing.arn]
  }
}

resource "aws_iam_user" "image_signer" {
  name          = "${var.project_name}-${var.environment}-image-signer"
  force_destroy = true

  tags = local.common_tags
}

resource "aws_iam_user_policy" "image_signer" {
  name   = "${var.project_name}-${var.environment}-image-signer"
  user   = aws_iam_user.image_signer.name
  policy = data.aws_iam_policy_document.image_signer.json
}
