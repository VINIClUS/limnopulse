package dynamo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type memberSnapshot struct {
	PK          string `dynamodbav:"PK"`
	SK          string `dynamodbav:"SK"`
	EntityType  string `dynamodbav:"entity_type"`
	TenantID    string `dynamodbav:"tenant_id"`
	RecipientID string `dynamodbav:"cognito_sub"`
	Role        string `dynamodbav:"role"`
	Status      string `dynamodbav:"status"`
	Version     int64  `dynamodbav:"version"`
	CreatedAt   string `dynamodbav:"created_at"`
}

func (member memberSnapshot) validate(tenantID string) error {
	if member.EntityType != "tenant_member" || member.TenantID != tenantID ||
		member.PK != "TENANT#"+tenantID || member.SK != "MEMBER#"+member.RecipientID ||
		member.RecipientID == "" || member.Role == "" || member.Status == "" || member.Version < 1 {
		return fmt.Errorf("tenant membership is malformed")
	}
	return nil
}

type membershipPage struct {
	Members    []memberSnapshot
	NextCursor string
}

func (store Store) queryMemberships(
	ctx context.Context,
	work relay.Work,
	pageSize int,
) (membershipPage, error) {
	values, err := attributevalue.MarshalMap(map[string]string{
		":pk": "TENANT#" + work.TenantID, ":member_prefix": "MEMBER#",
	})
	if err != nil {
		return membershipPage{}, err
	}
	input := &awssdk.QueryInput{
		TableName:                 aws.String(store.Table),
		KeyConditionExpression:    aws.String("#pk = :pk AND begins_with(#sk, :member_prefix)"),
		ExpressionAttributeNames:  map[string]string{"#pk": "PK", "#sk": "SK"},
		ExpressionAttributeValues: values, Limit: aws.Int32(int32(pageSize)),
		ConsistentRead: aws.Bool(true),
	}
	if work.Cursor != "" {
		input.ExclusiveStartKey, err = decodeBaseCursor(work.Cursor)
		if err != nil {
			return membershipPage{}, fmt.Errorf("decode expansion cursor: %w", err)
		}
	}
	output, err := store.Client.Query(ctx, input)
	if err != nil {
		return membershipPage{}, fmt.Errorf("query tenant memberships: %w", err)
	}
	page := membershipPage{Members: make([]memberSnapshot, 0, len(output.Items))}
	for _, item := range output.Items {
		var member memberSnapshot
		if err := attributevalue.UnmarshalMap(item, &member); err != nil {
			return membershipPage{}, fmt.Errorf("decode tenant membership: %w", err)
		}
		if err := member.validate(work.TenantID); err != nil {
			return membershipPage{}, err
		}
		if _, err := time.Parse(time.RFC3339Nano, member.CreatedAt); err != nil {
			return membershipPage{}, fmt.Errorf("tenant membership timestamp is malformed")
		}
		page.Members = append(page.Members, member)
	}
	if len(output.LastEvaluatedKey) != 0 {
		page.NextCursor, err = encodeBaseCursor(output.LastEvaluatedKey)
		if err != nil {
			return membershipPage{}, fmt.Errorf("encode expansion cursor: %w", err)
		}
	}
	return page, nil
}

func (store Store) getConsistent(
	ctx context.Context,
	pk string,
	sk string,
) (map[string]types.AttributeValue, error) {
	key, err := attributevalue.MarshalMap(map[string]string{"PK": pk, "SK": sk})
	if err != nil {
		return nil, err
	}
	output, err := store.Client.GetItem(ctx, &awssdk.GetItemInput{
		TableName: aws.String(store.Table), Key: key, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("read relay dependency: %w", err)
	}
	return output.Item, nil
}

type baseCursor struct {
	PK string `json:"pk"`
	SK string `json:"sk"`
}

func encodeBaseCursor(key map[string]types.AttributeValue) (string, error) {
	var decoded baseCursor
	if err := attributevalue.UnmarshalMap(key, &decoded); err != nil {
		return "", err
	}
	if decoded.PK == "" || decoded.SK == "" {
		return "", fmt.Errorf("base cursor is incomplete")
	}
	encoded, err := json.Marshal(decoded)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(encoded), nil
}

func decodeBaseCursor(cursor string) (map[string]types.AttributeValue, error) {
	encoded, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, err
	}
	var decoded baseCursor
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return nil, err
	}
	if strings.TrimSpace(decoded.PK) == "" || strings.TrimSpace(decoded.SK) == "" {
		return nil, fmt.Errorf("base cursor is incomplete")
	}
	return attributevalue.MarshalMap(decoded)
}
