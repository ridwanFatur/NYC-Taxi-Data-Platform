from datetime import datetime

import pytest

from taxi_etl.period import Period


def test_parse_and_bounds():
    period = Period.parse("2023-01")
    assert period.start == datetime(2023, 1, 1)
    assert period.end == datetime(2023, 2, 1)
    assert period.source_file == "yellow_tripdata_2023-01.parquet"


def test_december_rolls_over_to_next_year():
    assert Period.parse("2023-12").end == datetime(2024, 1, 1)


@pytest.mark.parametrize("value", ["2023-13", "2023-1", "23-01", "", "2023/01"])
def test_invalid_months_are_rejected(value):
    with pytest.raises(ValueError):
        Period.parse(value)
