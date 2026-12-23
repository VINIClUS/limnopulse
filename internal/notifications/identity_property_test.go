package notifications

import (
	"encoding/base64"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var (
	outboxIDPattern     = regexp.MustCompile(`^outbox_[0-9a-f]{64}$`)
	deliveryIDPattern   = regexp.MustCompile(`^del_[0-9a-f]{64}$`)
	subscriberIDPattern = regexp.MustCompile(`^sub_[0-9a-f]{64}$`)
)

func identityValue() *rapid.Generator[string] {
	return rapid.OneOf(
		rapid.StringMatching(`[A-Za-z0-9_#:./-]{1,24}`),
		rapid.String().Filter(func(value string) bool {
			return value != "" && !strings.ContainsRune(value, 0)
		}),
	)
}

func invalidIdentityValue() *rapid.Generator[string] {
	return rapid.OneOf(
		rapid.Just(""),
		rapid.Map(identityValue(), func(value string) string { return value + "\x00" }),
		rapid.Map(identityValue(), func(value string) string { return "\x00" + value }),
	)
}

func identityInstants() *rapid.Generator[time.Time] {
	return rapid.Custom(func(t *rapid.T) time.Time {
		at := time.Unix(rapid.Int64Range(0, 4_000_000_000).Draw(t, "seconds"), rapid.Int64Range(0, 999_999_999).Draw(t, "nanos"))
		return at.In(time.FixedZone("offset", rapid.IntRange(-14*3600, 14*3600).Draw(t, "offset_seconds")))
	})
}

func TestOutboxIDsAreDeterministicAndInjective(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		event := identityValue().Draw(t, "event")
		kind := rapid.SampledFrom(NotificationKinds()).Draw(t, "kind")
		otherEvent := rapid.OneOf(rapid.Just(event), identityValue()).Draw(t, "other_event")
		otherKind := rapid.SampledFrom(NotificationKinds()).Draw(t, "other_kind")

		outbox := OutboxID(event, kind)

		if !outboxIDPattern.MatchString(outbox) || OutboxID(event, kind) != outbox {
			t.Fatalf("OutboxID(%q, %q) = %q", event, kind, outbox)
		}
		same := event == otherEvent && kind == otherKind
		if (OutboxID(otherEvent, otherKind) == outbox) != same {
			t.Fatalf("OutboxID collision between (%q %q) and (%q %q)", event, kind, otherEvent, otherKind)
		}
	})
}

func TestDeliveryAndSubscriberIDsAreInjectiveAndRefuseInvalidParts(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		parts := [2]string{identityValue().Draw(t, "scope"), identityValue().Draw(t, "recipient")}
		other := [2]string{
			rapid.OneOf(rapid.Just(parts[0]), identityValue()).Draw(t, "other_scope"),
			rapid.OneOf(rapid.Just(parts[1]), identityValue()).Draw(t, "other_recipient"),
		}
		kind := rapid.SampledFrom(NotificationKinds()).Draw(t, "kind")
		builders := map[*regexp.Regexp]func([2]string) (string, error){
			deliveryIDPattern: func(parts [2]string) (string, error) {
				return NewDeliveryID(parts[0], kind, parts[1])
			},
			subscriberIDPattern: func(parts [2]string) (string, error) {
				return NewSubscriberID(parts[0], parts[1])
			},
		}
		bad := invalidIdentityValue().Draw(t, "bad")
		for pattern, build := range builders {
			id, err := build(parts)
			if err != nil || !pattern.MatchString(id) {
				t.Fatalf("identity of %q = %q, %v", parts, id, err)
			}
			if again, _ := build(other); (again == id) != (parts == other) {
				t.Fatalf("identity collision between %q and %q", parts, other)
			}
			for _, invalid := range [][2]string{{bad, parts[1]}, {parts[0], bad}} {
				if _, err := build(invalid); err == nil {
					t.Fatalf("identity accepted %q", invalid)
				}
			}
		}
		if _, err := NewDeliveryID(parts[0], NotificationKind(bad), parts[1]); err == nil {
			t.Fatalf("NewDeliveryID accepted kind %q", bad)
		}
	})
}

func TestRelayIndexKeysDecodeBackToTheirIdentity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		kind := rapid.SampledFrom(WorkKinds()).Draw(t, "kind")
		tenant := identityValue().Draw(t, "tenant")
		item := identityValue().Draw(t, "item")
		scheduled := identityInstants().Draw(t, "scheduled")

		key, err := BuildRelayIndexKey(kind, tenant, item, scheduled)
		if err != nil {
			t.Fatalf("BuildRelayIndexKey(%q, %q) error = %v", tenant, item, err)
		}
		bucket, _ := RelayBucket(kind, tenant, item)
		if key.Bucket != bucket || bucket < 0 || bucket >= RelayBucketCount ||
			key.PartitionKey != fmt.Sprintf("NOTIFICATION_RELAY#V1#BUCKET#%02d", bucket) {
			t.Fatalf("relay key %+v for bucket %d", key, bucket)
		}
		fields := strings.Split(key.SortKey, "#")
		if len(fields) != 4 || fields[0] != string(kind) || fields[1] != scheduled.UTC().Format("2006-01-02T15:04:05.000000000Z") {
			t.Fatalf("sort key %q", key.SortKey)
		}
		decodedTenant, tenantErr := base64.RawURLEncoding.DecodeString(fields[2])
		decodedItem, itemErr := base64.RawURLEncoding.DecodeString(fields[3])
		if tenantErr != nil || itemErr != nil || string(decodedTenant) != tenant || string(decodedItem) != item {
			t.Fatalf("sort key %q does not decode to (%q, %q)", key.SortKey, tenant, item)
		}
		utc, _ := BuildRelayIndexKey(kind, tenant, item, scheduled.UTC())
		if utc != key {
			t.Fatalf("relay key depends on the zone: %+v != %+v", utc, key)
		}
		if _, err := BuildRelayIndexKey(kind, invalidIdentityValue().Draw(t, "bad"), item, scheduled); err == nil {
			t.Fatalf("BuildRelayIndexKey accepted an invalid tenant")
		}
	})
}

func TestDeliveryStorageKeyEmbedsItsIdentities(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		outbox := identityValue().Draw(t, "outbox")
		delivery := identityValue().Draw(t, "delivery")

		key, err := DeliveryStorageKey(outbox, delivery)

		if err != nil || key != (StorageKey{PartitionKey: "NOTIFICATION_OUTBOX#" + outbox, SortKey: "DELIVERY#" + delivery}) {
			t.Fatalf("DeliveryStorageKey(%q, %q) = %+v, %v", outbox, delivery, key, err)
		}
		bad := invalidIdentityValue().Draw(t, "bad")
		if _, err := DeliveryStorageKey(outbox, bad); err == nil {
			t.Fatalf("DeliveryStorageKey accepted delivery %q", bad)
		}
		if _, err := DeliveryStorageKey(bad, delivery); err == nil {
			t.Fatalf("DeliveryStorageKey accepted outbox %q", bad)
		}
	})
}
