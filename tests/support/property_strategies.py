from datetime import UTC, datetime, timedelta, timezone, tzinfo

from hypothesis import strategies as st

from limnopulse_core.domain.ids import SAFE_ID_PATTERN

HEX_DIGITS = "0123456789abcdef"
MAX_OFFSET_MINUTES = 23 * 60 + 59
WINDOW_FIRST = datetime(1970, 1, 1)
WINDOW_LAST = datetime(2261, 12, 31, 23, 59, 59, 999_999)
PRINTABLE = st.characters(exclude_categories=("C", "Z")) | st.just(" ")


def canonical_ids(prefix: str) -> st.SearchStrategy[str]:
    return st.text(alphabet=HEX_DIGITS, min_size=32, max_size=32).map(
        lambda digits: f"{prefix}_{digits}"
    )


def safe_ids() -> st.SearchStrategy[str]:
    return st.from_regex(SAFE_ID_PATTERN, fullmatch=True)


def printable_text(min_size: int, max_size: int) -> st.SearchStrategy[str]:
    return st.text(alphabet=PRINTABLE, min_size=min_size, max_size=max_size)


def fixed_offsets() -> st.SearchStrategy[tzinfo]:
    return st.integers(-MAX_OFFSET_MINUTES, MAX_OFFSET_MINUTES).map(
        lambda minutes: timezone(timedelta(minutes=minutes))
    )


def utc_instants(
    first: datetime = WINDOW_FIRST, last: datetime = WINDOW_LAST
) -> st.SearchStrategy[datetime]:
    return st.datetimes(min_value=first, max_value=last, timezones=st.just(UTC))


def offset_instants(
    first: datetime = WINDOW_FIRST, last: datetime = WINDOW_LAST
) -> st.SearchStrategy[datetime]:
    return st.tuples(utc_instants(first, last), fixed_offsets()).map(
        lambda pair: pair[0].astimezone(pair[1])
    )
