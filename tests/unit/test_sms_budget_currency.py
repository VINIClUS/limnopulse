import pytest

from limnopulse_core.domain.billing import (
    BillingCurrency,
    InvoiceState,
    project_snapshot,
    reconcile,
)
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.plans import catalog_plan_version
from limnopulse_core.domain.sms_budget import new_sms_budget_period
from tests.support.billing_strategies import day, evidence, invoice, subscription, trial_account

FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
BUDGETS = {"starter@1": 0, "farm@1": 50, "pro@1": 250, "business@1": 1250}


@pytest.mark.parametrize("currency", BillingCurrency)
@pytest.mark.parametrize(("plan_version_id", "budget_minor"), BUDGETS.items())
def test_the_sms_budget_stays_in_usd_whatever_the_subscription_is_paid_in(
    plan_version_id: str, budget_minor: int, currency: BillingCurrency
) -> None:
    paid = subscription(FIRST, plan=plan_version_id).model_copy(update={"currency": currency})
    account = reconcile(trial_account(), evidence(0, paid), day(0))
    plan = catalog_plan_version(account.plan_version_id)
    assert plan is not None

    period = new_sms_budget_period(
        "2027-01", TenantEntitlements(project_snapshot(account, None, day(0)), plan)
    )

    assert account.billing_currency is currency
    assert (period.currency, period.monetary_limit_minor) == ("USD", budget_minor)
