from hypothesis import given
from hypothesis import strategies as st

from limnopulse_workers.billing_metrics import BILLING_METRICS
from limnopulse_workers.services.billing_pass_values import (
    PassCounts,
    PassMetric,
    PassValue,
    carried,
    counted,
    pass_values,
)

Recorded = tuple[str, float, dict[str, str]]

AGE = "billing_oldest_reconciliation_age_seconds"
UNREAD = "billing_unread_accounts"
ALWAYS_SENT = {
    ("BillingProviderErrors", "true"),
    ("BillingProviderErrors", "false"),
    ("BillingPassesFailed", None),
    ("BillingUnreadAccounts", None),
    ("BillingNoticesUndelivered", None),
}
AGE_SENT = ("BillingOldestReconciliationAgeSeconds", None)


@st.composite
def recorded_metrics(draw: st.DrawFn) -> Recorded:
    name = draw(st.sampled_from(sorted(BILLING_METRICS)))
    labels = {
        label: draw(st.sampled_from(sorted(allowed)))
        for label, allowed in BILLING_METRICS[name].items()
    }
    value = draw(st.integers(0, 10_000)) if name in (AGE, UNREAD) else 1
    return name, value, labels


RECORDS = st.lists(recorded_metrics(), max_size=40)


def folded(records: list[Recorded], start: PassCounts | None = None) -> PassCounts:
    counts = start or PassCounts()
    for name, value, labels in records:
        counts = counted(counts, name, value, labels)
    return counts


def sent(counts: PassCounts) -> dict[tuple[str, str | None], float]:
    return {
        (value.metric.value, value.dimensions.get("Retryable")): value.value
        for value in pass_values(counts)
    }


def total(records: list[Recorded], name: str, label: str, accepted: set[str]) -> int:
    return sum(found == name and labels[label] in accepted for found, _, labels in records)


@given(RECORDS)
def test_every_fault_is_counted_once(records: list[Recorded]) -> None:
    found = sent(folded(records))

    for retryable in ("true", "false"):
        assert found[("BillingProviderErrors", retryable)] == total(
            records, "billing_provider_errors_total", "retryable", {retryable}
        )
    assert found[("BillingPassesFailed", None)] == total(
        records, "billing_passes_total", "result", {"failed"}
    )
    assert found[("BillingNoticesUndelivered", None)] == total(
        records, "billing_notices_total", "result", {"undelivered", "no_member"}
    )


@given(RECORDS)
def test_the_age_is_of_the_last_round_and_the_unread_accounts_are_the_most(
    records: list[Recorded],
) -> None:
    found = sent(folded(records))
    ages = [value for name, value, _ in records if name == AGE]
    unread = [value for name, value, _ in records if name == UNREAD]

    assert found.get(AGE_SENT) == (ages[-1] if ages else None)
    assert found[("BillingUnreadAccounts", None)] == max(unread, default=0)


@given(RECORDS)
def test_zeros_are_sent_and_only_the_age_may_be_missing(records: list[Recorded]) -> None:
    values = pass_values(folded(records))

    assert ALWAYS_SENT <= set(sent(folded(records))) <= ALWAYS_SENT | {AGE_SENT}
    assert len(values) == len(sent(folded(records)))
    assert all(value.value >= 0 for value in values)


@given(RECORDS)
def test_the_dimensions_are_closed(records: list[Recorded]) -> None:
    for value in pass_values(folded(records)):
        dimensions = value.dimensions
        assert dimensions.pop("Role") == "billing-worker"
        if value.metric is PassMetric.PROVIDER_ERRORS:
            assert dimensions.pop("Retryable") in {"true", "false"}
        assert dimensions == {}


@given(RECORDS, RECORDS)
def test_unsent_faults_are_carried_and_an_old_age_is_not(
    unsent: list[Recorded], later: list[Recorded]
) -> None:
    before, after = folded(unsent), folded(later)
    kept = sent(carried(before, after))
    together = sent(folded(unsent + later))

    for key in ALWAYS_SENT:
        assert kept[key] == together[key]
    assert kept.get(AGE_SENT) == sent(after).get(AGE_SENT)


def test_a_clean_round_keeps_the_unread_accounts_of_an_unsent_one() -> None:
    unsent = carried(folded([(UNREAD, 3, {})]), PassCounts())

    counts = folded([(UNREAD, 0, {})], unsent)

    assert sent(counts)[("BillingUnreadAccounts", None)] == 3


def test_a_pass_without_accounts_sends_zeros() -> None:
    counts = folded(
        [(AGE, 0.0, {}), (UNREAD, 0, {}), ("billing_passes_total", 1, {"result": "completed"})]
    )

    assert sent(counts) == {key: 0 for key in ALWAYS_SENT | {AGE_SENT}}
    assert PassValue(PassMetric.PASSES_FAILED, 0) in pass_values(counts)
