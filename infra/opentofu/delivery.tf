data "aws_caller_identity" "delivery" {}

data "aws_iam_policy_document" "external_secrets_runtime" {
  statement {
    sid    = "ReadParameters"
    effect = "Allow"
    actions = [
      "ssm:GetParameter",
      "ssm:GetParameters",
      "ssm:GetParametersByPath",
      "ssm:DescribeParameters",
    ]
    resources = [
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/*",
    ]
  }

  statement {
    sid     = "DenyDeliveryAndBootstrapParameters"
    effect  = "Deny"
    actions = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]
    resources = [
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/build",
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/build/*",
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/bootstrap",
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/bootstrap/*",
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
    sid    = "ReadParameters"
    effect = "Allow"
    actions = [
      "ssm:GetParameter",
      "ssm:GetParameters",
      "ssm:GetParametersByPath",
      "ssm:DescribeParameters",
    ]
    resources = [
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/build",
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.delivery.account_id}:parameter/${var.project_name}/${var.environment}/build/*",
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

resource "aws_iam_user_policy" "external_secrets_runtime" {
  name   = "${var.project_name}-${var.environment}-external-secrets-runtime"
  user   = aws_iam_user.external_secrets_runtime.name
  policy = data.aws_iam_policy_document.external_secrets_runtime.json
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
