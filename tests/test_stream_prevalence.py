import pytest

from scripts.plan_stream_prevalence import expected_positive_window_rate


def test_no_bursts_means_no_positive_windows():
    assert expected_positive_window_rate(0, 1500) == 0


def test_single_event_expectation_matches_stationary_anomalous_fraction():
    probability = 0.001
    stationary_anomalous_fraction = probability * 40 / (1 + probability * 40)
    assert expected_positive_window_rate(probability, 1) == pytest.approx(
        stationary_anomalous_fraction / 5
    )


def test_longer_windows_and_more_frequent_bursts_raise_expected_prevalence():
    assert (
        expected_positive_window_rate(0.0001, 500)
        < expected_positive_window_rate(0.0001, 1500)
        < expected_positive_window_rate(0.002, 1500)
    )
