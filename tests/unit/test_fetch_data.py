from fetch_data import extract


def row(hour, second=0, faulty="0"):
    return f"101;26;350;{hour};0;{second};170;4.000;5;2;1;68;{faulty};6170;1;0"


def test_keeps_the_valid_rows_of_one_hour_with_their_row_numbers():
    lines = [row(15), row(16), row(16, second=1, faulty="1"), row(16, second=2), row(17)]

    assert list(extract(lines, hour=16)) == [f"{row(16)};2", f"{row(16, second=2)};4"]
