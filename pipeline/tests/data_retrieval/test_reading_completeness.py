from datetime import datetime, timezone

from pipeline.data_retrieval.reading_completeness import find_missing_reading_ranges

HALF_HOUR_IN_SECONDS = 1800
NOVEMBER_FIRST_2026_UTC = 1793491200
NOVEMBER_TWENTY_FIRST_2026_UTC = 1795219200
DECEMBER_FIRST_2026_UTC = 1796083200


def half_hourly_readings(first_timestamp, exclusive_last_timestamp, value=0.1):
    return [
        [timestamp, value]
        for timestamp in range(
            first_timestamp, exclusive_last_timestamp, HALF_HOUR_IN_SECONDS
        )
    ]


def utc(*date_parts):
    return datetime(*date_parts, tzinfo=timezone.utc)


def test_complete_month_has_no_missing_ranges():
    readings = half_hourly_readings(NOVEMBER_FIRST_2026_UTC, DECEMBER_FIRST_2026_UTC)

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 30, 23, 59, 59)
    )

    assert missing_ranges == []


def test_readings_that_stop_mid_month_report_the_missing_tail():
    readings = half_hourly_readings(
        NOVEMBER_FIRST_2026_UTC, NOVEMBER_TWENTY_FIRST_2026_UTC
    )

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 30, 23, 59, 59)
    )

    assert missing_ranges == [(utc(2026, 11, 21), utc(2026, 12, 1))]


def test_separate_gaps_are_reported_as_separate_ranges():
    readings = [
        reading
        for reading in half_hourly_readings(
            NOVEMBER_FIRST_2026_UTC, NOVEMBER_FIRST_2026_UTC + 10 * HALF_HOUR_IN_SECONDS
        )
        if reading[0]
        not in (
            NOVEMBER_FIRST_2026_UTC + 2 * HALF_HOUR_IN_SECONDS,
            NOVEMBER_FIRST_2026_UTC + 6 * HALF_HOUR_IN_SECONDS,
            NOVEMBER_FIRST_2026_UTC + 7 * HALF_HOUR_IN_SECONDS,
        )
    ]

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 1, 4, 59, 59)
    )

    assert missing_ranges == [
        (utc(2026, 11, 1, 1, 0), utc(2026, 11, 1, 1, 30)),
        (utc(2026, 11, 1, 3, 0), utc(2026, 11, 1, 4, 0)),
    ]


def test_unfinished_current_period_is_not_required():
    readings = half_hourly_readings(
        NOVEMBER_FIRST_2026_UTC, NOVEMBER_FIRST_2026_UTC + 36 * HALF_HOUR_IN_SECONDS
    )

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 1, 18, 4, 13, 500000)
    )

    assert missing_ranges == []


def test_no_readings_report_the_whole_requested_range():
    missing_ranges = find_missing_reading_ranges(
        [], datetime(2026, 11, 1), datetime(2026, 11, 30, 23, 59, 59)
    )

    assert missing_ranges == [(utc(2026, 11, 1), utc(2026, 12, 1))]


def test_millisecond_timestamps_are_recognised():
    readings = [
        [timestamp * 1000, value]
        for timestamp, value in half_hourly_readings(
            NOVEMBER_FIRST_2026_UTC, DECEMBER_FIRST_2026_UTC
        )
    ]

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 30, 23, 59, 59)
    )

    assert missing_ranges == []


def test_readings_without_a_value_count_as_missing():
    readings = half_hourly_readings(
        NOVEMBER_FIRST_2026_UTC, NOVEMBER_FIRST_2026_UTC + 4 * HALF_HOUR_IN_SECONDS
    )
    readings[1][1] = None

    missing_ranges = find_missing_reading_ranges(
        readings, datetime(2026, 11, 1), datetime(2026, 11, 1, 1, 59, 59)
    )

    assert missing_ranges == [(utc(2026, 11, 1, 0, 30), utc(2026, 11, 1, 1, 0))]


def test_unsupported_period_skips_the_check():
    missing_ranges = find_missing_reading_ranges(
        [], datetime(2026, 11, 1), datetime(2026, 11, 30), period="P1M"
    )

    assert missing_ranges == []
