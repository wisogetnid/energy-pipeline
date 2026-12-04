import math
from datetime import datetime, timezone
from typing import List, Optional, Sequence, Tuple, Union

SECONDS_PER_READING_PERIOD = {
    "PT1M": 60,
    "PT30M": 1800,
    "PT1H": 3600,
    "P1D": 86400,
}
LARGEST_TIMESTAMP_IN_SECONDS = 9999999999

Reading = Sequence[Union[int, float, None]]
MissingReadingRange = Tuple[datetime, datetime]


def _timestamp_in_seconds(timestamp: Union[int, float]) -> int:
    if timestamp > LARGEST_TIMESTAMP_IN_SECONDS:
        return int(timestamp // 1000)
    return int(timestamp)


def _datetime_in_seconds_treating_naive_as_utc(moment: datetime) -> int:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(moment.timestamp())


def _utc_datetime(seconds: int) -> datetime:
    return datetime.fromtimestamp(seconds, timezone.utc)


def _completed_period_starts(
    start_date: datetime, inclusive_end_date: datetime, period_seconds: int
) -> range:
    start_seconds = _datetime_in_seconds_treating_naive_as_utc(start_date)
    exclusive_end_seconds = (
        _datetime_in_seconds_treating_naive_as_utc(inclusive_end_date) + 1
    )
    first_period_start = math.ceil(start_seconds / period_seconds) * period_seconds
    last_completed_period_end = exclusive_end_seconds - period_seconds
    return range(first_period_start, last_completed_period_end + 1, period_seconds)


def find_missing_reading_ranges(
    readings: Sequence[Reading],
    start_date: datetime,
    inclusive_end_date: datetime,
    period: str = "PT30M",
) -> List[MissingReadingRange]:
    period_seconds = SECONDS_PER_READING_PERIOD.get(period)
    if period_seconds is None:
        return []

    period_starts_with_a_value = {
        _timestamp_in_seconds(timestamp)
        for timestamp, value in readings
        if value is not None
    }

    missing_ranges: List[MissingReadingRange] = []
    current_gap_start: Optional[int] = None
    current_gap_end: Optional[int] = None

    for period_start in _completed_period_starts(
        start_date, inclusive_end_date, period_seconds
    ):
        if period_start in period_starts_with_a_value:
            continue
        if current_gap_end == period_start:
            current_gap_end = period_start + period_seconds
            continue
        if current_gap_start is not None and current_gap_end is not None:
            missing_ranges.append(
                (_utc_datetime(current_gap_start), _utc_datetime(current_gap_end))
            )
        current_gap_start = period_start
        current_gap_end = period_start + period_seconds

    if current_gap_start is not None and current_gap_end is not None:
        missing_ranges.append(
            (_utc_datetime(current_gap_start), _utc_datetime(current_gap_end))
        )

    return missing_ranges
