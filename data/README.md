# Road data extract

`tms_2026-12-16_16.csv.gz` holds 81,924 vehicle passings at 20 Finnish road sensor stations on
16 December 2026, from 16:00 to 17:00 Finnish time.

Source: Fintraffic / [digitraffic.fi](https://www.digitraffic.fi/en/road-traffic/lam/), raw traffic
measurement (TMS) data, licence [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

Changes made to the source: only hour 16 is kept, rows the sensor marked as faulty are left out, and
each row's number in its station file is added as a last column. `scripts/fetch_data.py` creates the
file.

No header, `;` between columns:

station, year, day of year, hour, minute, second, milliseconds, length (m), lane, direction,
vehicle class, speed (km/h), faulty flag, total time, time interval, queue start, row number.

The source calls column 7 hundredths of a second, but its values are milliseconds. Times are Finnish
local time.
