from datetime import datetime

from pipeline.ui.data_retrieval_ui import DataRetrievalUI

NOVEMBER_FIRST_2026_UTC = 1793491200
HALF_HOUR_IN_SECONDS = 1800


def glowmarkt_ui_fetching_first_two_hours_of_november():
    ui = DataRetrievalUI()
    ui.client_type = "glowmarkt"
    ui.selected_resource_name = "electricity consumption"
    ui.start_date = datetime(2026, 11, 1)
    ui.end_date = datetime(2026, 11, 1, 1, 59, 59)
    return ui


def test_incomplete_readings_print_and_return_a_warning(capsys):
    ui = glowmarkt_ui_fetching_first_two_hours_of_november()
    readings_missing_last_hour = [
        [NOVEMBER_FIRST_2026_UTC, 0.1],
        [NOVEMBER_FIRST_2026_UTC + HALF_HOUR_IN_SECONDS, 0.1],
    ]

    warnings = ui._report_missing_readings(readings_missing_last_hour)

    assert warnings == [
        "electricity consumption: no readings from 2026-11-01 01:00 to 2026-11-01 02:00 UTC"
    ]
    assert "WARNING" in capsys.readouterr().out


def test_complete_readings_produce_no_warning(capsys):
    ui = glowmarkt_ui_fetching_first_two_hours_of_november()
    complete_readings = [
        [NOVEMBER_FIRST_2026_UTC + slot * HALF_HOUR_IN_SECONDS, 0.1]
        for slot in range(4)
    ]

    warnings = ui._report_missing_readings(complete_readings)

    assert warnings == []
    assert "WARNING" not in capsys.readouterr().out


def test_non_glowmarkt_sources_are_not_checked():
    ui = glowmarkt_ui_fetching_first_two_hours_of_november()
    ui.client_type = "n3rgy"

    assert ui._report_missing_readings([]) == []
