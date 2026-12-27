import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from hashlib import sha256

from limnopulse_api.services.billing import (
    BillingAuthor,
    BillingDetail,
    BillingGateway,
    BillingRefused,
    BillingStore,
    ask_provider,
    provider_refusal,
    require_account,
)
from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.core.errors import (
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    NotFoundError,
)
from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingCurrency,
    BillingInterval,
)
from limnopulse_core.repositories.billing import CheckoutRequest, CheckoutState, OpenCheckout
from limnopulse_core.repositories.billing_requests import ProviderKeyPurpose

WRITE_ATTEMPTS = 4
KEY_KEEPS_ITS_REQUEST = frozenset(
    {
        BillingProviderErrorCode.CONNECTION_FAILED,
        BillingProviderErrorCode.RATE_LIMITED,
        BillingProviderErrorCode.REQUEST_IN_PROGRESS,
    }
)


class BillingReturnPath(StrEnum):
    BILLING = "/settings/billing"
    SUCCESS = "/settings/billing/success"


@dataclass(frozen=True)
class CheckoutOrder:
    plan_version_id: str
    interval: BillingInterval
    currency: BillingCurrency
    success_path: BillingReturnPath
    cancel_path: BillingReturnPath

    def is_served_by(self, checkout: OpenCheckout) -> bool:
        return (checkout.plan_version_id, checkout.interval, checkout.currency) == (
            self.plan_version_id,
            self.interval,
            self.currency,
        )


def checkout_key(order: CheckoutOrder, customer: str, replaced: str | None, attempt: int) -> str:
    identity = [
        order.plan_version_id,
        order.interval.value,
        order.currency.value,
        order.success_path.value,
        order.cancel_path.value,
        customer,
        replaced,
        attempt,
    ]
    return sha256(json.dumps(identity).encode()).hexdigest()


class BillingCheckoutService:
    def __init__(
        self, store: BillingStore, gateway: BillingGateway, *, clock: Callable[[], datetime]
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._provider = gateway.provider
        self._clock = clock

    async def open_checkout(self, order: CheckoutOrder, author: BillingAuthor) -> OpenCheckout:
        self._gateway.require_offer(order.plan_version_id, order.interval, order.currency)
        customer = await self._customer(author)
        for _ in range(WRITE_ATTEMPTS):
            stored = await self._store.get_open_checkout(author.tenant_id)
            state = await self._stored_state(stored)
            await self._require_no_subscription(customer, stored, state)
            if stored is not None and state is CheckoutState.OPEN:
                if order.is_served_by(stored):
                    return stored
                await self._expire(stored)
            opened = await self._open(order, customer, author.tenant_id, stored)
            if opened is None:
                continue
            try:
                await self._store.replace_open_checkout(
                    opened, expected_session_id=None if stored is None else stored.session_id
                )
            except ConflictError:
                await self._drop_unless_stored(opened)
                continue
            return opened
        raise BillingRefused(BillingDetail.ACCOUNT_BUSY)

    async def open_portal(self, author: BillingAuthor) -> str:
        account = await require_account(self._store, author.tenant_id)
        customer = account.provider_customer_id
        if customer is None:
            raise BillingRefused(BillingDetail.CUSTOMER_MISSING)
        return await ask_provider(
            self._provider.open_portal(customer, return_url=self._url(BillingReturnPath.BILLING)),
            missing=BillingDetail.CUSTOMER_MISSING,
        )

    def _url(self, path: BillingReturnPath) -> str:
        return f"{self._gateway.web_base_url}{path.value}"

    async def _customer(self, author: BillingAuthor) -> str:
        for _ in range(WRITE_ATTEMPTS):
            account = await require_account(self._store, author.tenant_id)
            if account.provider_customer_id is not None:
                return account.provider_customer_id
            customer = await self._new_customer(author.tenant_id)
            linked = await self._link(account, customer, author)
            if linked is not None:
                return linked
        raise BillingRefused(BillingDetail.ACCOUNT_BUSY)

    async def _link(
        self, account: BillingAccount, customer: str, author: BillingAuthor
    ) -> str | None:
        audit = author.event("billing.customer_linked", self._clock(), evidence=(customer,))
        try:
            await self._store.link_provider_customer(
                account.tenant_id,
                BILLING_PROVIDER_KEY,
                customer,
                expected_version=account.version,
                audit=audit,
            )
        except ConflictError:
            return None
        return customer

    async def _new_customer(self, tenant_id: str) -> str:
        purpose = ProviderKeyPurpose.CUSTOMER
        attempt = await self._store.get_key_attempt(tenant_id, purpose)
        try:
            return await self._provider.create_customer(
                tenant_id, idempotency_key=f"{tenant_id}:customer:{attempt}"
            )
        except ConflictError:
            await self._store.advance_key_attempt(tenant_id, purpose, spent=attempt)
            raise BillingRefused(BillingDetail.PROVIDER_UNAVAILABLE) from None
        except BillingProviderError as error:
            if error.code not in KEY_KEEPS_ITS_REQUEST:
                await self._store.advance_key_attempt(tenant_id, purpose, spent=attempt)
            raise provider_refusal(error) from None

    async def _stored_state(self, stored: OpenCheckout | None) -> CheckoutState | None:
        if stored is None:
            return None
        try:
            return await self._provider.read_checkout(stored.session_id)
        except BillingProviderError as error:
            if error.code is BillingProviderErrorCode.OBJECT_MISSING:
                return CheckoutState.EXPIRED
            raise provider_refusal(error) from None

    async def _require_no_subscription(
        self, customer: str, stored: OpenCheckout | None, state: CheckoutState | None
    ) -> None:
        evidence = await ask_provider(
            self._provider.retrieve_evidence(customer), missing=BillingDetail.CUSTOMER_MISSING
        )
        live = [item for item in evidence.subscriptions if item.live]
        if any(item.first_paid_at is not None for item in live):
            raise BillingRefused(BillingDetail.SUBSCRIPTION_EXISTS)
        if live:
            raise BillingRefused(BillingDetail.FIRST_PAYMENT_PENDING)
        if (
            stored is not None
            and state is CheckoutState.COMPLETE
            and self._clock() < stored.expires_at
        ):
            raise BillingRefused(BillingDetail.CHECKOUT_COMPLETED)

    async def _expire(self, stored: OpenCheckout) -> None:
        try:
            await self._provider.expire_checkout(stored.session_id)
        except ConflictError:
            raise BillingRefused(BillingDetail.CHECKOUT_COMPLETED) from None
        except NotFoundError:
            return
        except BillingProviderError as error:
            raise provider_refusal(error) from None

    async def _open(
        self, order: CheckoutOrder, customer: str, tenant_id: str, replaced: OpenCheckout | None
    ) -> OpenCheckout | None:
        purpose = ProviderKeyPurpose.CHECKOUT
        attempt = await self._store.get_key_attempt(tenant_id, purpose)
        session_id = None if replaced is None else replaced.session_id
        request = CheckoutRequest(
            tenant_id=tenant_id,
            provider_customer_id=customer,
            plan_version_id=order.plan_version_id,
            interval=order.interval,
            currency=order.currency,
            success_url=self._url(order.success_path),
            cancel_url=self._url(order.cancel_path),
            idempotency_key=checkout_key(order, customer, session_id, attempt),
        )
        try:
            return await self._provider.open_checkout(request)
        except ConflictError:
            await self._store.advance_key_attempt(tenant_id, purpose, spent=attempt)
            return None
        except NotFoundError:
            raise BillingRefused(BillingDetail.CUSTOMER_MISSING) from None
        except BillingProviderError as error:
            if error.code not in KEY_KEEPS_ITS_REQUEST:
                await self._store.advance_key_attempt(tenant_id, purpose, spent=attempt)
            raise provider_refusal(error) from None

    async def _drop_unless_stored(self, opened: OpenCheckout) -> None:
        stored = await self._store.get_open_checkout(opened.tenant_id)
        if stored is not None and stored.session_id == opened.session_id:
            return
        try:
            await self._provider.expire_checkout(opened.session_id)
        except (ConflictError, NotFoundError):
            return
        except BillingProviderError as error:
            provider_refusal(error)
