"""Regression tests: output data variable name must match request.variable."""

import os

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from one_pass.opa import Opa
from init_tests import temp_directory  # noqa: F401 — pytest fixture

TIME_STEPS = 24
LAT_SIZE = 12
LON_SIZE = 10
VARIABLE = "pr"


def _unnamed_hourly_data_array() -> xr.DataArray:
    rng = np.random.RandomState(99)
    data = rng.exponential(scale=2.0, size=(TIME_STEPS, LAT_SIZE, LON_SIZE))
    time_coords = pd.date_range("2021-01-01", periods=TIME_STEPS, freq="h")
    lat_coords = np.linspace(-30, 30, LAT_SIZE)
    lon_coords = np.linspace(-50, 50, LON_SIZE)
    da = xr.DataArray(
        data,
        dims=["time", "lat", "lon"],
        coords={"time": time_coords, "lat": lat_coords, "lon": lon_coords},
    )
    assert da.name is None
    return da


def _base_request(temp_directory, stat: str, **overrides):
    req = {
        "stat": stat,
        "stat_freq": "daily",
        "output_freq": "daily",
        "time_step": 60,
        "variable": VARIABLE,
        "save": False,
        "checkpoint": True,
        "checkpoint_filepath": temp_directory,
        "save_filepath": temp_directory,
    }
    req.update(overrides)
    return req


def _assert_variable_name(result, variable: str = VARIABLE):
    assert result is not None
    assert variable in result.data_vars
    assert "None" not in result.data_vars


@pytest.mark.parametrize("stat", ["mean", "percentile"])
def test_output_variable_name_unnamed_data_array(temp_directory, stat):
    """Unnamed DataArray input must not produce a NetCDF variable named 'None'."""
    overrides = {}
    if stat == "percentile":
        overrides["percentile_list"] = [0.1, 0.5, 0.9]
    opa = Opa(_base_request(temp_directory, stat, **overrides), keep_checkpoints=False)
    result = opa.compute(_unnamed_hourly_data_array())
    _assert_variable_name(result)


def test_output_variable_name_unnamed_data_array_with_mask(temp_directory):
    """Masked percentile run still names the main variable from the request."""
    rng = np.random.RandomState(42)
    mask_array = rng.random((LAT_SIZE, LON_SIZE)) < 0.6
    mask_path = os.path.join(temp_directory, "mask.npy")
    np.save(mask_path, mask_array)

    opa = Opa(
        _base_request(
            temp_directory,
            "percentile",
            mask=mask_path,
            percentile_list=[0.5],
        ),
        keep_checkpoints=False,
    )
    result = opa.compute(_unnamed_hourly_data_array())
    _assert_variable_name(result)
    assert "mask" in result.data_vars
