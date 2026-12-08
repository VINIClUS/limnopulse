# Both tables use the AWS-owned key (enabled = false): same AES-256 at rest, no KMS request
# per caller every 5 minutes (~17k/month on aws/dynamodb) and no key policy to manage.
# The block stays explicit: it is Optional+Computed, so removing it keeps the old key.
resource "aws_dynamodb_table" "domain" {
  name         = var.dynamodb_domain_table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "PK"
  range_key    = "SK"

  attribute {
    name = "PK"
    type = "S"
  }

  attribute {
    name = "SK"
    type = "S"
  }

  attribute {
    name = "GSI1PK"
    type = "S"
  }

  attribute {
    name = "GSI1SK"
    type = "S"
  }

  attribute {
    name = "GSI2PK"
    type = "S"
  }

  attribute {
    name = "GSI2SK"
    type = "S"
  }

  attribute {
    name = "GSI3PK"
    type = "S"
  }

  attribute {
    name = "GSI3SK"
    type = "S"
  }

  attribute {
    name = "relay_gsi_pk"
    type = "S"
  }

  attribute {
    name = "relay_gsi_sk"
    type = "S"
  }

  global_secondary_index {
    name            = "AlertEvaluationByDue"
    hash_key        = "GSI1PK"
    range_key       = "GSI1SK"
    projection_type = "KEYS_ONLY"
  }

  global_secondary_index {
    name            = "AlertEventsByTenantTime"
    hash_key        = "GSI2PK"
    range_key       = "GSI2SK"
    projection_type = "ALL"
  }

  global_secondary_index {
    name            = "ActiveAlertEventsByTenantTime"
    hash_key        = "GSI3PK"
    range_key       = "GSI3SK"
    projection_type = "ALL"
  }

  global_secondary_index {
    name               = "NotificationRelayByAvailableAt"
    hash_key           = "relay_gsi_pk"
    range_key          = "relay_gsi_sk"
    projection_type    = "INCLUDE"
    non_key_attributes = ["relay_work_kind"]
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = false
  }
}

resource "aws_dynamodb_table" "audit" {
  name                        = var.dynamodb_audit_table
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = "PK"
  range_key                   = "SK"
  deletion_protection_enabled = true

  attribute {
    name = "PK"
    type = "S"
  }

  attribute {
    name = "SK"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = false
  }
}

data "aws_iam_policy_document" "audit_table_immutability" {
  statement {
    sid    = "NoPrincipalUpdatesOrDeletesAuditItems"
    effect = "Deny"
    actions = [
      "dynamodb:BatchWriteItem",
      "dynamodb:DeleteItem",
      "dynamodb:PartiQLDelete",
      "dynamodb:PartiQLUpdate",
      "dynamodb:UpdateItem",
    ]
    resources = [aws_dynamodb_table.audit.arn]

    principals {
      type        = "*"
      identifiers = ["*"]
    }
  }
}

resource "aws_dynamodb_resource_policy" "audit" {
  resource_arn = aws_dynamodb_table.audit.arn
  policy       = data.aws_iam_policy_document.audit_table_immutability.json
}
