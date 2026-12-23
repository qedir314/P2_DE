import pytest
from fetch_data import extract, output_path


def row(hour, second=0, faulty="0"):
    return f"101;26;350;{hour};0;{second};170;4.000;5;2;1;68;{faulty};6170;1;0"


def test_keeps_the_valid_rows_of_one_hour_with_their_row_numbers():
    lines = [row(15), row(16), row(16, second=1, faulty="1"), row(16, second=2), row(17)]

    assert list(extract(lines, 16, 17)) == [f"{row(16)};2", f"{row(16, second=2)};4"]


def test_the_last_hour_of_a_range_is_left_out():
    lines = [row(hour) for hour in range(11, 20)]

    kept = [line.split(";")[3] for line in extract(lines, 12, 18)]

    assert kept == ["12", "13", "14", "15", "16", "17"]


@pytest.mark.parametrize(
    ("hours", "name"),
    [((16, 17), "tms_2026-12-16_16.csv.gz"), ((12, 18), "tms_2026-12-16_12-18.csv.gz")],
)
def test_the_file_is_named_after_its_hours(hours, name):
    assert output_path(*hours).name == name
