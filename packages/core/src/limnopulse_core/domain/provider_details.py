import re
from collections.abc import Iterator, Mapping
from typing import Annotated

from pydantic import AfterValidator, PlainSerializer

PROVIDER_DETAIL_KEY_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"
MAX_PROVIDER_DETAILS = 16
MAX_PROVIDER_DETAIL_VALUE_LENGTH = 512

_KEY = re.compile(PROVIDER_DETAIL_KEY_PATTERN)
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_PRIVATE_KEY = re.compile(r"private\s+key", re.IGNORECASE)
_PEM_BOUNDARY = "-----BEGIN"


class FrozenDetails(Mapping[str, str]):
    def __init__(self, items: Mapping[str, str]) -> None:
        self._items = dict(items)

    def __getitem__(self, key: str) -> str:
        return self._items[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __hash__(self) -> int:
        return hash(frozenset(self._items.items()))

    def __repr__(self) -> str:
        return f"FrozenDetails({self._items!r})"


def names_private_key(text: str) -> bool:
    return _PRIVATE_KEY.search(text) is not None


def holds_key_material(text: str) -> bool:
    return _PEM_BOUNDARY in text or names_private_key(text)


def require_provider_details(details: Mapping[str, str]) -> FrozenDetails:
    if len(details) > MAX_PROVIDER_DETAILS:
        raise ValueError(f"at most {MAX_PROVIDER_DETAILS} provider details")
    for key, value in details.items():
        if _KEY.fullmatch(key) is None:
            raise ValueError("provider detail keys must match " + PROVIDER_DETAIL_KEY_PATTERN)
        if len(value) > MAX_PROVIDER_DETAIL_VALUE_LENGTH:
            raise ValueError(
                f"provider detail values must be at most {MAX_PROVIDER_DETAIL_VALUE_LENGTH} "
                "characters"
            )
        if _CONTROL.search(value) is not None:
            raise ValueError("provider detail values must not contain control characters")
        if holds_key_material(value):
            raise ValueError("provider detail values must not hold PEM blocks or key material")
    return FrozenDetails(details)


def _as_dict(details: Mapping[str, str]) -> dict[str, str]:
    return dict(details)


ProviderDetails = Annotated[
    Mapping[str, str],
    AfterValidator(require_provider_details),
    PlainSerializer(_as_dict, return_type=dict[str, str]),
]
