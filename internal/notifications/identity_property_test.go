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
	outboxIDPattern   = regexp.MustCompile(`^outbox_[0-9a-f]{64}$`)
	deliveryIDPattern = regexp.MustCompile(`^del_[0-9a-f]{64}$`)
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

func swapASCIICase(value string) string {
	return strings.Map(func(character rune) rune {
		switch {
		case character >= 'a' && character <= 'z':
			return character - 'a' + 'A'
		case character >= 'A' && character <= 'Z':
			return character - 'A' + 'a'
		default:
			return character
		}
	}, value)
}

func TestOutboxIDsAreDeterministicAndInjective(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		event := identityValue().Draw(t, "event")
		channel := rapid.SampledFrom(Channels()).Draw(t, "channel")
		kind := rapid.SampledFrom(NotificationKinds()).Draw(t, "kind")
		otherEvent := rapid.OneOf(rapid.Just(event), identityValue()).Draw(t, "other_event")
		otherChannel := rapid.SampledFrom(Channels()).Draw(t, "other_channel")
		otherKind := rapid.SampledFrom(NotificationKinds()).Draw(t, "other_kind")

		outbox := OutboxID(event, channel, kind)

		if !outboxIDPattern.MatchString(outbox) || OutboxID(event, channel, kind) != outbox {
			t.Fatalf("OutboxID(%q, %q, %q) = %q", event, channel, kind, outbox)
		}
		same := event == otherEvent && channel == otherChannel && kind == otherKind
		if (OutboxID(otherEvent, otherChannel, otherKind) == outbox) != same {
			t.Fatalf("OutboxID collision between (%q %q %q) and (%q %q %q)", event, channel, kind, otherEvent, otherChannel, otherKind)
		}
	})
}

func TestDeliveryIDsAreInjectiveAndRefuseInvalidParts(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		parts := [2]string{identityValue().Draw(t, "event"), identityValue().Draw(t, "recipient")}
		other := [2]string{
			rapid.OneOf(rapid.Just(parts[0]), identityValue()).Draw(t, "other_event"),
			rapid.OneOf(rapid.Just(parts[1]), identityValue()).Draw(t, "other_recipient"),
		}
		kind := rapid.SampledFrom(NotificationKinds()).Draw(t, "kind")
		channel := rapid.SampledFrom(Channels()).Draw(t, "channel")

		delivery, err := NewDeliveryID(parts[0], kind, channel, parts[1])
		if err != nil || !deliveryIDPattern.MatchString(delivery) {
			t.Fatalf("NewDeliveryID(%q, %q) = %q, %v", parts[0], parts[1], delivery, err)
		}
		again, _ := NewDeliveryID(other[0], kind, channel, other[1])
		if (again == delivery) != (parts == other) {
			t.Fatalf("NewDeliveryID collision between %q and %q", parts, other)
		}
		bad := invalidIdentityValue().Draw(t, "bad")
		if _, err := NewDeliveryID(bad, kind, channel, parts[1]); err == nil {
			t.Fatalf("NewDeliveryID accepted event %q", bad)
		}
		if _, err := NewDeliveryID(parts[0], kind, channel, bad); err == nil {
			t.Fatalf("NewDeliveryID accepted recipient %q", bad)
		}
		if _, err := NewDeliveryID(parts[0], NotificationKind(bad), channel, parts[1]); err == nil {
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

func TestStorageKeysEmbedTheirIdentities(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		outbox := identityValue().Draw(t, "outbox")
		delivery := identityValue().Draw(t, "delivery")
		attempt := identityValue().Draw(t, "attempt")

		deliveryKey, deliveryErr := DeliveryStorageKey(outbox, delivery)
		attemptKey, attemptErr := AttemptStorageKey(delivery, attempt)

		if deliveryErr != nil || deliveryKey != (StorageKey{PartitionKey: "NOTIFICATION_OUTBOX#" + outbox, SortKey: "DELIVERY#" + delivery}) {
			t.Fatalf("DeliveryStorageKey(%q, %q) = %+v, %v", outbox, delivery, deliveryKey, deliveryErr)
		}
		if attemptErr != nil || attemptKey != (StorageKey{PartitionKey: "NOTIFICATION_DELIVERY#" + delivery, SortKey: "ATTEMPT#" + attempt}) {
			t.Fatalf("AttemptStorageKey(%q, %q) = %+v, %v", delivery, attempt, attemptKey, attemptErr)
		}
		bad := invalidIdentityValue().Draw(t, "bad")
		if _, err := DeliveryStorageKey(outbox, bad); err == nil {
			t.Fatalf("DeliveryStorageKey accepted %q", bad)
		}
		if _, err := AttemptStorageKey(bad, attempt); err == nil {
			t.Fatalf("AttemptStorageKey accepted %q", bad)
		}
	})
}

func TestDeliverabilityKeysIgnoreASCIICase(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		email := rapid.StringMatching(`[A-Za-z0-9._%+-]{1,20}@[A-Za-z0-9-]{1,12}\.[A-Za-z]{2,6}`).Draw(t, "email")

		key, err := DeliverabilityStorageKey(email)
		swapped, swappedErr := DeliverabilityStorageKey(swapASCIICase(email))
		legacy, legacyErr := LegacyDeliverabilityStorageKey(email)

		if err != nil || swappedErr != nil || legacyErr != nil || key != swapped || key.SortKey != "DELIVERABILITY" {
			t.Fatalf("deliverability keys for %q: %+v %+v", email, key, swapped)
		}
		if (legacy == key) != (strings.ToLower(email) == email) {
			t.Fatalf("legacy key for %q: %+v vs %+v", email, legacy, key)
		}
	})
}
