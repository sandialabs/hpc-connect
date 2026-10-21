import pytest

from hpc_connect.util.time import hhmmss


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
