import json
import re
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import stripe

API_VERSION = "2026-12-16.endive"
PAGE_SIZE = 2
Document = dict[str, Any]


@dataclass(frozen=True)
class Call:
    method: str
    path: str
    params: Document
    headers: dict[str, str]


class StubError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        *,
        param: str | None = None,
        kind: str = "invalid_request_error",
        decline_code: str | None = None,
        message: str = "private provider text buyer@example.com",
    ) -> None:
        super().__init__(code)
        self.status = status
        self.body = {
            "error": {
                "type": kind,
                "code": code,
                "decline_code": decline_code,
                "param": param,
                "message": message,
            }
        }


def form(encoded: str | bytes | None) -> Document:
    if not encoded:
        return {}
    text = encoded.decode() if isinstance(encoded, bytes) else encoded
    root: Document = {}
    for name, value in parse_qsl(text, keep_blank_values=True):
        head, *rest = re.findall(r"[^\[\]]+", name)
        node = root
        for key, following in zip([head, *rest], rest, strict=False):
            node = node.setdefault(key, {})
            assert following
        node[[head, *rest][-1]] = value
    return _lists(root)


def _lists(value: Any) -> Any:
    if not isinstance(value, dict):
        return value
    items = {key: _lists(child) for key, child in value.items()}
    if items and all(key.isdigit() for key in items):
        return [items[key] for key in sorted(items, key=int)]
    return items


def _missing(param: str) -> StubError:
    return StubError(404, "resource_missing", param=param)


@dataclass
class StripeStub:
    now: int
    livemode: bool = False
    objects: dict[str, Document] = field(default_factory=dict)
    prices: dict[str, Document] = field(default_factory=dict)
    calls: list[Call] = field(default_factory=list)
    failures: list[Callable[[], tuple[str, int, dict[str, str]]]] = field(default_factory=list)
    lose_responses: int = 0
    decline: tuple[str, str | None] | None = None
    before: Callable[[Call], None] | None = None
    _replays: dict[str, tuple[Call, str, int]] = field(default_factory=dict)
    _counter: int = 0

    def add(self, document: Document) -> Document:
        document.setdefault("livemode", self.livemode)
        document.setdefault("created", self.now)
        self.objects[document["id"]] = document
        return document

    def next_id(self, prefix: str) -> str:
        self._counter += 1
        return f"{prefix}_{self._counter}"

    def writes(self) -> list[Call]:
        return [call for call in self.calls if call.method == "post"]

    def handle(
        self, method: str, url: str, headers: Mapping[str, str], body: Any
    ) -> tuple[str, int, dict[str, str]]:
        parts = urlsplit(url)
        params = form(parts.query) if method == "get" else form(body)
        call = Call(method, parts.path, params, dict(headers))
        self.calls.append(call)
        assert headers["Stripe-Version"] == API_VERSION
        if self.failures:
            return self.failures.pop(0)()
        if self.before is not None:
            self.before(call)
        text, status = self._respond(call)
        if method == "post" and self.lose_responses:
            self.lose_responses -= 1
            raise stripe.APIConnectionError("connection lost", should_retry=True)
        return text, status, {"request-id": "req_1"}

    def _respond(self, call: Call) -> tuple[str, int]:
        key = call.headers.get("Idempotency-Key") if call.method == "post" else None
        if key is not None and key in self._replays:
            first, text, status = self._replays[key]
            if (first.path, first.params) != (call.path, call.params):
                error = StubError(400, "idempotency_key_reused", kind="idempotency_error")
                return json.dumps(error.body), 400
            return text, status
        try:
            document, status = self._route(call), 200
        except StubError as error:
            document, status = error.body, error.status
        text = json.dumps(document)
        if key is not None:
            self._replays[key] = (call, text, status)
        return text, status

    def _route(self, call: Call) -> Document:
        for method, pattern, handler in _ROUTES:
            match = re.fullmatch(pattern, call.path)
            if method == call.method and match is not None:
                return deepcopy(handler(self, call.params, *match.groups()))
        raise AssertionError(f"unrouted call {call.method} {call.path}")

    def _get(self, kind: str, name: str, param: str = "id") -> Document:
        found = self.objects.get(name)
        if found is None or found["object"] != kind:
            raise _missing(param)
        return found

    def _page(self, url: str, found: list[Document], params: Document) -> Document:
        after = params.get("starting_after")
        names = [document["id"] for document in found]
        start = names.index(after) + 1 if after else 0
        size = min(PAGE_SIZE, int(params.get("limit", 10)))
        return {
            "object": "list",
            "url": url,
            "data": found[start : start + size],
            "has_more": start + size < len(found),
        }

    def _of_customer(self, kind: str, params: Document) -> list[Document]:
        self._get("customer", params["customer"], "customer")
        found = [
            document
            for document in self.objects.values()
            if document["object"] == kind and document.get("customer") == params["customer"]
        ]
        return sorted(found, key=lambda item: (-(item["created"] or 0), item["id"]))

    def create_customer(self, params: Document) -> Document:
        return self.add({"id": self.next_id("cus"), "object": "customer", **params})

    def get_customer(self, params: Document, name: str) -> Document:
        return self._get("customer", name)

    def create_session(self, params: Document) -> Document:
        self._get("customer", params["customer"], "customer")
        if params["line_items"][0]["price"] not in self.prices:
            raise _missing("line_items[0][price]")
        name = self.next_id("cs_test")
        return self.add(
            {
                "id": name,
                "object": "checkout.session",
                "customer": params["customer"],
                "mode": params["mode"],
                "status": "open",
                "url": f"https://checkout.example/{name}",
                "expires_at": self.now + 86_400,
            }
        )

    def get_session(self, params: Document, name: str) -> Document:
        return self._get("checkout.session", name, "session")

    def expire_session(self, params: Document, name: str) -> Document:
        session = self.get_session(params, name)
        if session["status"] != "open":
            raise StubError(400, "", param=None)
        session.update(status="expired", url=None)
        return session

    def get_configuration(self, params: Document, name: str) -> Document:
        return self._get("billing_portal.configuration", name, "configuration")

    def create_portal_session(self, params: Document) -> Document:
        self._get("customer", params["customer"], "customer")
        self._get("billing_portal.configuration", params["configuration"], "configuration")
        return {
            "id": self.next_id("bps"),
            "object": "billing_portal.session",
            "customer": params["customer"],
            "livemode": self.livemode,
            "url": f"https://portal.example/{params['customer']}",
        }

    def list_subscriptions(self, params: Document) -> Document:
        found = self._of_customer("subscription", params)
        if params.get("status") != "all":
            found = [item for item in found if item["status"] != "canceled"]
        return self._page("/v1/subscriptions", found, params)

    def get_subscription(self, params: Document, name: str) -> Document:
        found = self._get("subscription", name)
        if "schedule" in params.get("expand", []) and found["schedule"] is not None:
            return {**found, "schedule": self._get("subscription_schedule", found["schedule"])}
        return found

    def update_subscription(self, params: Document, name: str) -> Document:
        subscription = self._get("subscription", name)
        if self.decline is not None:
            assert params["payment_behavior"] == "error_if_incomplete"
            code, reason = self.decline
            raise StubError(402, code, kind="card_error", decline_code=reason)
        (change,) = params["items"]
        (item,) = subscription["items"]["data"]
        assert change["id"] == item["id"]
        item["price"] = deepcopy(self.prices[change["price"]])
        item["quantity"] = int(change.get("quantity", 1))
        return subscription

    def list_invoices(self, params: Document) -> Document:
        found = [
            item
            for item in self._of_customer("invoice", params)
            if params.get("status") in (None, item["status"])
            and params.get("subscription") in (None, _owner(item))
        ]
        page = self._page("/v1/invoices", found, params)
        return {**page, "data": [self._shown(item, params) for item in page["data"]]}

    def _shown(self, invoice: Document, params: Document) -> Document:
        shown = {**invoice, "lines": self._lines_page(invoice, {})}
        payments = self._payments_page(invoice, {})
        if "data.payments" in params.get("expand", []):
            shown["payments"] = payments
        else:
            shown.pop("payments", None)
        return shown

    def _lines_page(self, invoice: Document, params: Document) -> Document:
        return self._page(f"/v1/invoices/{invoice['id']}/lines", invoice["lines"], params)

    def _payments_page(self, invoice: Document, params: Document) -> Document:
        return self._page("/v1/invoice_payments", invoice["payments"], params)

    def list_lines(self, params: Document, name: str) -> Document:
        return self._lines_page(self._get("invoice", name), params)

    def list_invoice_payments(self, params: Document) -> Document:
        return self._payments_page(self._get("invoice", params["invoice"]), params)

    def list_payment_intents(self, params: Document) -> Document:
        return self._page(
            "/v1/payment_intents", self._of_customer("payment_intent", params), params
        )

    def get_payment_intent(self, params: Document, name: str) -> Document:
        return self._get("payment_intent", name)

    def get_charge(self, params: Document, name: str) -> Document:
        return self._get("charge", name)

    def list_charges(self, params: Document) -> Document:
        return self._page("/v1/charges", self._of_customer("charge", params), params)

    def get_price(self, params: Document, name: str) -> Document:
        if name not in self.prices:
            raise _missing("price")
        return {"livemode": self.livemode, **self.prices[name]}

    def create_preview(self, params: Document) -> Document:
        self._get("customer", params["customer"], "customer")
        subscription = self._get("subscription", params["subscription"], "subscription")
        details = params["subscription_details"]
        price = self.prices[details["items"][0]["price"]]
        prorated = details["proration_behavior"] == "always_invoice"
        assert prorated == ("proration_date" in details)
        return {
            "id": "upcoming_in_1",
            "object": "invoice",
            "livemode": self.livemode,
            "currency": subscription["currency"],
            "amount_due": price["unit_amount"] // (2 if prorated else 1),
        }

    def create_schedule(self, params: Document) -> Document:
        subscription = self._get("subscription", params["from_subscription"], "from_subscription")
        if subscription["schedule"] is not None:
            raise StubError(400, "", param="from_subscription")
        (item,) = subscription["items"]["data"]
        window = {
            "start_date": item["current_period_start"],
            "end_date": item["current_period_end"],
        }
        schedule = self.add(
            {
                "id": self.next_id("sub_sched"),
                "object": "subscription_schedule",
                "customer": subscription["customer"],
                "subscription": subscription["id"],
                "status": "active",
                "end_behavior": "release",
                "current_phase": window,
                "phases": [
                    _phase(
                        {
                            **window,
                            "metadata": subscription["metadata"],
                            "default_payment_method": subscription["default_payment_method"],
                            "trial_end": subscription.get("trial_end"),
                        },
                        item["price"]["id"],
                    )
                ],
            }
        )
        subscription["schedule"] = schedule["id"]
        return schedule

    def get_schedule(self, params: Document, name: str) -> Document:
        return self._get("subscription_schedule", name)

    def update_schedule(self, params: Document, name: str) -> Document:
        schedule = self._get("subscription_schedule", name)
        if schedule["status"] != "active":
            raise StubError(400, "")
        phases = []
        start = int(params["phases"][0]["start_date"])
        if start != schedule["current_phase"]["start_date"]:
            raise StubError(400, "", param="phases")
        for sent in params["phases"]:
            (item,) = sent["items"]
            assert ("end_date" in sent) != ("duration" in sent)
            if "end_date" in sent:
                end = int(sent["end_date"])
            else:
                length = {"month": 30, "year": 365}[sent["duration"]["interval"]]
                end = start + length * int(sent["duration"]["interval_count"]) * 86_400
            if end <= start:
                raise StubError(400, "", param="phases")
            window = {"start_date": start, "end_date": end}
            tax = {"enabled": sent.get("automatic_tax", {}).get("enabled") == "true"}
            phases.append({**_phase({**sent, **window}, item["price"]), "automatic_tax": tax})
            start = end
        schedule.update(phases=phases, end_behavior=params["end_behavior"])
        (item,) = self.objects[schedule["subscription"]]["items"]["data"]
        (running,) = params["phases"][0]["items"]
        item["price"] = deepcopy(self.prices[running["price"]])
        item["quantity"] = int(running["quantity"])
        return schedule

    def release_schedule(self, params: Document, name: str) -> Document:
        schedule = self._get("subscription_schedule", name)
        if schedule["status"] != "active":
            raise StubError(400, "")
        self.objects[schedule["subscription"]]["schedule"] = None
        schedule.update(status="released", subscription=None, current_phase=None)
        return schedule


def _owner(invoice: Document) -> object:
    return ((invoice["parent"] or {}).get("subscription_details") or {}).get("subscription")


def _phase(values: Document, price: str) -> Document:
    return {
        "collection_method": None,
        "default_payment_method": values.get("default_payment_method"),
        "default_tax_rates": [{"id": rate} for rate in values.get("default_tax_rates", [])],
        "discounts": [
            {"coupon": None, "promotion_code": None, **discount}
            for discount in values.get("discounts", [])
        ],
        "metadata": values.get("metadata", {}),
        "proration_behavior": values.get("proration_behavior", "create_prorations"),
        "start_date": values["start_date"],
        "end_date": values["end_date"],
        "trial_end": values.get("trial_end"),
        "items": [
            {
                "price": price,
                "quantity": 1,
                "metadata": {},
                "discounts": [],
                "tax_rates": [],
            }
        ],
    }


_ROUTES: tuple[tuple[str, str, Callable[..., Document]], ...] = (
    ("post", r"/v1/customers", StripeStub.create_customer),
    ("get", r"/v1/customers/([^/]+)", StripeStub.get_customer),
    ("post", r"/v1/checkout/sessions", StripeStub.create_session),
    ("get", r"/v1/checkout/sessions/([^/]+)", StripeStub.get_session),
    ("post", r"/v1/checkout/sessions/([^/]+)/expire", StripeStub.expire_session),
    ("get", r"/v1/billing_portal/configurations/([^/]+)", StripeStub.get_configuration),
    ("post", r"/v1/billing_portal/sessions", StripeStub.create_portal_session),
    ("get", r"/v1/subscriptions", StripeStub.list_subscriptions),
    ("get", r"/v1/subscriptions/([^/]+)", StripeStub.get_subscription),
    ("post", r"/v1/subscriptions/([^/]+)", StripeStub.update_subscription),
    ("get", r"/v1/invoices", StripeStub.list_invoices),
    ("get", r"/v1/prices/([^/]+)", StripeStub.get_price),
    ("post", r"/v1/invoices/create_preview", StripeStub.create_preview),
    ("get", r"/v1/invoices/([^/]+)/lines", StripeStub.list_lines),
    ("get", r"/v1/invoice_payments", StripeStub.list_invoice_payments),
    ("get", r"/v1/payment_intents", StripeStub.list_payment_intents),
    ("get", r"/v1/payment_intents/([^/]+)", StripeStub.get_payment_intent),
    ("get", r"/v1/charges", StripeStub.list_charges),
    ("get", r"/v1/charges/([^/]+)", StripeStub.get_charge),
    ("post", r"/v1/subscription_schedules", StripeStub.create_schedule),
    ("get", r"/v1/subscription_schedules/([^/]+)", StripeStub.get_schedule),
    ("post", r"/v1/subscription_schedules/([^/]+)", StripeStub.update_schedule),
    ("post", r"/v1/subscription_schedules/([^/]+)/release", StripeStub.release_schedule),
)


def route_of(method: str, path: str) -> tuple[str, str]:
    return next(
        (listed, pattern)
        for listed, pattern, _ in _ROUTES
        if listed == method and re.fullmatch(pattern, path)
    )


class StubTransport(stripe.HTTPClient):
    name = "stub"

    def __init__(self, stub: StripeStub) -> None:
        super().__init__()
        setattr(self, "_sleep_time_seconds", lambda _: 0.0)
        self.stub = stub

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None,
        post_data: Any = None,
        **_: Any,
    ) -> tuple[str, int, Mapping[str, str]]:
        return self.stub.handle(method, url, headers or {}, post_data)

    def close(self) -> None:
        return None
