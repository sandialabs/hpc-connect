import pytest

from hpc_connect.util.time import hhmmss
from hpc_connect.util.time import time_in_seconds


def test_hhmmss_does_not_wrap_after_24_hours():
    assert hhmmss(25 * 3600) == "25:00:00"


def test_hhmmss_formats_large_elapsed_hours():
    assert hhmmss((49 * 3600) + (2 * 60) + 3) == "49:02:03"


def test_hhmmss_formats_none_as_placeholder():
    assert hhmmss(None) == "--:--:--"


def test_hhmmss_formats_sub_threshold_with_fractional_precision():
    assert hhmmss(1.25) == "00:00:01.25"


def test_hhmmss_rejects_negative_durations():
    with pytest.raises(ValueError, match="nonnegative duration"):
        hhmmss(-1)


@pytest.mark.parametrize(
    "duration,seconds", [("10:30", 630), ("01:00:01.5", 3601.5), ("-00:10", -10), ("1h30m", 5400)]
)
def test_time_in_seconds(duration, seconds, capsys):
    assert time_in_seconds(duration) == seconds
    assert capsys.readouterr().out == ""
