"""Tests for bias-adjustment request keys and adapter wiring."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import xarray as xr

from one_pass.request import Request
from one_pass.statistics import bias_correction as ba_module

BA_MAX_OUTPUT = 500.0 / 3600.0


def _ba_request_dict(save_dir, ref_dir, **overrides):
    base = {
        "stat": "raw",
        "time_step": 60,
        "variable": "pr",
        "checkpoint": False,
        "save": True,
        "save_filepath": save_dir,
        "bias_adjust": True,
        "ba_reference_dir": ref_dir,
    }
    base.update(overrides)
    return base


def test_ba_new_field_defaults(tmp_path):
    req = Request.parse(
        _ba_request_dict(str(tmp_path / "save"), str(tmp_path / "ref")),
        logger=logging.getLogger("test"),
    )
    assert req.ba_detrend_skip_years == 10
    assert req.ba_detrend_method == "centered"
    assert req.ba_detrend_start_year is None
    assert req.ba_detrend_slope_file is None
    assert req.ba_correct_dry_days is False
    assert req.ba_future_dry_day_weight == 10
    assert req.ba_dry_day_criteria is False
    assert req.ba_min_wet_fraction == 0.15
    assert req.ba_max_dry_day_factor == 2.0
    assert req.ba_max_output == pytest.approx(BA_MAX_OUTPUT)
    assert req.ba_cluster is False


@pytest.mark.parametrize(
    "field,value,match",
    [
        ("ba_agg_method", "badvalue", "ba_agg_method must be"),
        ("ba_future_method", "badvalue", "ba_future_method must be"),
        ("ba_detrend_method", "linear", "ba_detrend_method must be"),
    ],
)
def test_ba_validation_rejects_bad_enums(tmp_path, field, value, match):
    paths = (str(tmp_path / "save"), str(tmp_path / "ref"))
    with pytest.raises(ValueError, match=match):
        Request.parse(
            _ba_request_dict(*paths, **{field: value}),
            logger=logging.getLogger("test"),
        )


def test_ba_dry_day_criteria_requires_correct_dry_days(tmp_path):
    with pytest.raises(ValueError, match="ba_dry_day_criteria requires"):
        Request.parse(
            _ba_request_dict(
                str(tmp_path / "save"),
                str(tmp_path / "ref"),
                ba_dry_day_criteria=True,
                ba_correct_dry_days=False,
            ),
            logger=logging.getLogger("test"),
        )


def test_ba_detrend_slope_file_must_exist(tmp_path):
    with pytest.raises(ValueError, match="ba_detrend_slope_file"):
        Request.parse(
            _ba_request_dict(
                str(tmp_path / "save"),
                str(tmp_path / "ref"),
                ba_detrend_slope_file="/no/such/slopes.nc",
            ),
            logger=logging.getLogger("test"),
        )


def _minimal_request(**kwargs):
    req = MagicMock()
    req.bias_adjust = True
    req.ba_reference_dir = "/ref"
    req.save_filepath = "/save"
    req.ba_lower_threshold = -np.inf
    req.ba_non_negative = False
    req.ba_agg_method = "sum"
    req.ba_future_method = "additive"
    req.ba_future_weight = 1.0
    req.ba_future_start_date = "9999-12-31"
    req.ba_detrend = False
    req.ba_detrend_skip_years = 10
    req.ba_detrend_method = "centered"
    req.ba_detrend_start_year = None
    req.ba_detrend_slope_file = None
    req.ba_transform_method = None
    req.ba_ref_trend_year = None
    req.ba_correct_dry_days = True
    req.ba_future_dry_day_weight = 10
    req.ba_dry_day_criteria = False
    req.ba_min_wet_fraction = 0.15
    req.ba_max_dry_day_factor = 2.0
    req.ba_max_output = BA_MAX_OUTPUT
    req.ba_cluster = False
    for key, val in kwargs.items():
        setattr(req, key, val)
    return req


def _tiny_data():
    times = np.array(["2000-01-01"], dtype="datetime64[ns]")
    return xr.DataArray(
        np.ones((1, 2, 2)),
        dims=["time", "lat", "lon"],
        coords={"time": times},
        name="pr",
    )


@patch.object(ba_module, "run")
def test_adapter_forwards_new_kwargs(mock_run):
    mock_run.return_value = _tiny_data()
    req = _minimal_request(ba_detrend_method="anchored", ba_detrend_start_year=1990)
    ba_module.bias_adjust(_tiny_data(), req)
    _, kwargs = mock_run.call_args
    assert kwargs["detrend_method"] == "anchored"
    assert kwargs["detrend_start_year"] == 1990
    assert kwargs["correct_dry_days"] is True
    assert kwargs["evaluate"] is False
    assert kwargs["cluster"] is False


@patch.object(ba_module, "run")
def test_adapter_cluster_sets_evaluate(mock_run):
    mock_run.return_value = _tiny_data()
    req = _minimal_request(ba_cluster=True)
    ba_module.bias_adjust(_tiny_data(), req)
    _, kwargs = mock_run.call_args
    assert kwargs["evaluate"] is True
    assert kwargs["cluster"] is True
