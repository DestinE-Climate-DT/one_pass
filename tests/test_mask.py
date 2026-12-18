"""Tests for mask functionality in OPA statistics.

Tests cover:
    1. Mask file creation and loading via fixtures
    2. End-to-end computation with and without mask for percentile and histogram
    3. Verification that masked regions produce NaN (percentile) / 0 (histogram counts)
       and unmasked regions produce non-NaN values
    4. Comparison of results at unmasked positions between masked and unmasked runs
    5. Validation errors in _validate_mask (wrong types, missing files, wrong extensions,
       unsupported stats, etc.)
    6. NetCDF mask: loading, coordinate validation, end-to-end equivalence with .npy mask
    7. Singleton non-time spatial dimensions (e.g. height=1) are accepted transparently
       and produce results identical to plain 3-D data.
"""

import os
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from one_pass.log import get_logger
from one_pass.opa import Opa
from one_pass.options import StatKey, FrequencyKey
from one_pass.request import Request, RequestError


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

LAT_SIZE = 12
LON_SIZE = 10
MASK_SEED = 42
MASK_FRACTION = 0.6  # fraction of points that are UNmasked (True)


@pytest.fixture(scope="module")
def temp_directory():
    """Temporary directory shared across all tests in this module."""
    with TemporaryDirectory() as tmpdir:
        yield tmpdir


@pytest.fixture(scope="module")
def mask_array():
    """Create a seeded random boolean mask (2D: lat × lon).

    True  → valid / unmasked point
    False → masked point (should become NaN in output)
    """
    rng = np.random.RandomState(MASK_SEED)
    return rng.random((LAT_SIZE, LON_SIZE)) < MASK_FRACTION


@pytest.fixture(scope="module")
def mask_file(temp_directory, mask_array):
    """Write the mask to a .npy file and return the path."""
    path = os.path.join(temp_directory, "test_mask.npy")
    np.save(path, mask_array)
    return path


@pytest.fixture(scope="module")
def mask_file_nc(temp_directory, mask_array):
    """Write the mask to a .nc file with lat/lon coordinates and return the path.

    Coordinates match those of ``test_data`` so coordinate validation passes.
    """
    lat_coords = np.linspace(-30, 30, LAT_SIZE)
    lon_coords = np.linspace(-50, 50, LON_SIZE)
    mask_da = xr.DataArray(
        mask_array,
        dims=["lat", "lon"],
        coords={"lat": lat_coords, "lon": lon_coords},
        name="mask",
    )
    path = os.path.join(temp_directory, "test_mask.nc")
    mask_da.to_dataset(name="mask").to_netcdf(path)
    return path


TIME_STEPS = 24  # Exactly 1 day (1 complete daily period)


@pytest.fixture(scope="module")
def test_data():
    """Deterministic synthetic dataset (24 hourly timesteps, 12 lat × 10 lon).

    Exactly one complete day of hourly data starting 2021-01-01 00:00.
    Using a single period avoids multi-period edge cases and isolates
    the mask-related logic.
    """
    rng = np.random.RandomState(12345)
    data = rng.exponential(scale=2.0, size=(TIME_STEPS, LAT_SIZE, LON_SIZE))

    # Add spatial gradient and temporal cycle
    for i in range(LAT_SIZE):
        data[:, i, :] *= 1.0 + 0.3 * (i / LAT_SIZE)
    for t in range(TIME_STEPS):
        data[t, :, :] *= 1.0 + 0.2 * np.sin(2 * np.pi * t / 24)

    # Zero out very small values (dry periods)
    data[data < 0.05] = 0.0

    time_coords = pd.date_range("2021-01-01", periods=TIME_STEPS, freq="h")
    lat_coords = np.linspace(-30, 30, LAT_SIZE)
    lon_coords = np.linspace(-50, 50, LON_SIZE)

    return xr.Dataset(
        {
            "pr": xr.DataArray(
                data,
                dims=["time", "lat", "lon"],
                coords={
                    "time": time_coords,
                    "lat": lat_coords,
                    "lon": lon_coords,
                },
            )
        }
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _run_opa(request_dict, test_data, *, chunk_size=TIME_STEPS, workers=1):
    """Run an OPA computation feeding *test_data* in chunks.

    Default chunk_size = TIME_STEPS processes the full day in one go,
    which avoids multi-period shape validation issues.
    """
    opa = Opa(request_dict, keep_checkpoints=False, workers=workers)
    result = None
    n_time = test_data.sizes["time"]
    for i in range(0, n_time, chunk_size):
        chunk = test_data.isel(time=slice(i, min(i + chunk_size, n_time)))
        result = opa.compute(chunk)
    return result


def _base_request(temp_directory, stat: str, **overrides):
    """Build a base request dict."""
    req = {
        "stat": stat,
        "stat_freq": "daily",
        "output_freq": "daily",
        "time_step": 60,
        "variable": "pr",
        "save": False,
        "checkpoint": True,
        "checkpoint_filepath": temp_directory,
        "save_filepath": temp_directory,
    }
    req.update(overrides)
    return req


# ===================================================================
# A) Tests for _validate_mask errors
# ===================================================================


def _make_request(temp_directory, stat, **overrides):
    """Build a Request object with a logger (needed for __post_init__)."""
    return Request(
        **_base_request(temp_directory, stat, **overrides),
        _logger=get_logger("test_mask"),
    )


class TestValidateMask:
    """Tests for the ``_validate_mask`` function invoked during Request init."""

    def test_mask_with_mean_raises_request_error(self, temp_directory, mask_file):
        """Mask is only allowed for histogram / percentile."""
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "mean", mask=mask_file)

    def test_mask_with_std_raises_request_error(self, temp_directory, mask_file):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "std", mask=mask_file)

    def test_mask_with_var_raises_request_error(self, temp_directory, mask_file):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "var", mask=mask_file)

    def test_mask_with_min_raises_request_error(self, temp_directory, mask_file):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "min", mask=mask_file)

    def test_mask_with_max_raises_request_error(self, temp_directory, mask_file):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "max", mask=mask_file)

    def test_mask_with_sum_raises_request_error(self, temp_directory, mask_file):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(temp_directory, "sum", mask=mask_file)

    def test_mask_with_thresh_exceed_raises_request_error(
        self, temp_directory, mask_file
    ):
        with pytest.raises(RequestError, match="Mask can only be used"):
            _make_request(
                temp_directory,
                "thresh_exceed",
                mask=mask_file,
                thresh_exceed=[0.001],
            )

    def test_mask_file_not_found(self, temp_directory):
        """Non-existent file should raise FileNotFoundError."""
        fake_path = os.path.join(temp_directory, "nonexistent.npy")
        with pytest.raises(FileNotFoundError, match="Mask file not found"):
            _make_request(temp_directory, "percentile", mask=fake_path)

    def test_mask_wrong_extension(self, temp_directory):
        """Non-.npy / non-.nc extension should raise ValueError."""
        bad_path = os.path.join(temp_directory, "mask.csv")
        # Create a dummy file so the "file not found" check passes
        with open(bad_path, "w") as f:
            f.write("dummy")
        with pytest.raises(ValueError, match=".npy or .nc"):
            _make_request(temp_directory, "percentile", mask=bad_path)

    def test_mask_wrong_type_int(self, temp_directory):
        """Mask given as int should raise TypeError."""
        with pytest.raises(TypeError, match="mask must be of type str or Path"):
            _make_request(temp_directory, "percentile", mask=42)

    def test_mask_wrong_type_list(self, temp_directory):
        """Mask given as list should raise TypeError."""
        with pytest.raises(TypeError, match="mask must be of type str or Path"):
            _make_request(temp_directory, "percentile", mask=[True, False])

    def test_mask_empty_file(self, temp_directory):
        """Empty .npy file should raise ValueError."""
        empty_path = os.path.join(temp_directory, "empty_mask.npy")
        with open(empty_path, "w") as f:
            pass  # create empty file
        with pytest.raises(ValueError, match="Mask file is empty"):
            _make_request(temp_directory, "percentile", mask=empty_path)

    def test_mask_accepted_for_percentile(self, temp_directory, mask_file):
        """Mask should be accepted (no error) for percentile stat."""
        req = _make_request(temp_directory, "percentile", mask=mask_file)
        assert req.mask == Path(mask_file)

    def test_mask_accepted_for_histogram(self, temp_directory, mask_file):
        """Mask should be accepted (no error) for histogram stat."""
        req = _make_request(
            temp_directory,
            "histogram",
            mask=mask_file,
            bins=10,
            range=[0.0, 10.0],
        )
        assert req.mask == Path(mask_file)

    def test_mask_none_is_accepted(self, temp_directory):
        """When mask is None (default), no error is raised."""
        req = _make_request(temp_directory, "mean")
        assert req.mask is None

    def test_mask_as_path_object(self, temp_directory, mask_file):
        """Mask given as a Path object should be accepted."""
        req = _make_request(temp_directory, "percentile", mask=Path(mask_file))
        assert req.mask == Path(mask_file)

    def test_mask_nc_accepted_for_percentile(self, temp_directory, mask_file_nc):
        """A .nc mask file should be accepted (no error) for percentile stat."""
        req = _make_request(temp_directory, "percentile", mask=mask_file_nc)
        assert req.mask == Path(mask_file_nc)

    def test_mask_nc_accepted_for_histogram(self, temp_directory, mask_file_nc):
        """A .nc mask file should be accepted (no error) for histogram stat."""
        req = _make_request(
            temp_directory,
            "histogram",
            mask=mask_file_nc,
            bins=10,
            range=[0.0, 10.0],
        )
        assert req.mask == Path(mask_file_nc)

    def test_mask_nc_missing_mask_variable_raises(self, temp_directory):
        """A .nc file without a 'mask' variable should raise ValueError at Opa init."""
        bad_nc_path = os.path.join(temp_directory, "bad_mask_no_var.nc")
        xr.Dataset({"data": xr.DataArray([1, 2, 3])}).to_netcdf(bad_nc_path)
        with pytest.raises(ValueError, match="does not contain a 'mask' variable"):
            from one_pass.datasetinfo import DatasetInfo

            DatasetInfo.from_mask(bad_nc_path)

    def test_mask_nc_missing_lat_raises(self, temp_directory):
        """A .nc mask without a 'lat' dimension should raise ValueError."""
        bad_nc_path = os.path.join(temp_directory, "bad_mask_no_lat.nc")
        da = xr.DataArray(
            np.ones((LON_SIZE,), dtype=bool),
            dims=["lon"],
            coords={"lon": np.linspace(-50, 50, LON_SIZE)},
            name="mask",
        )
        da.to_dataset(name="mask").to_netcdf(bad_nc_path)
        with pytest.raises(ValueError, match="missing required dimension 'lat'"):
            from one_pass.datasetinfo import DatasetInfo

            DatasetInfo.from_mask(bad_nc_path)


# ===================================================================
# B) End-to-end tests: percentile with and without mask
# ===================================================================


class TestPercentileMask:
    """End-to-end tests for percentile computation with a mask."""

    @pytest.fixture(autouse=True)
    def _dirs(self, temp_directory):
        """Provide separate checkpoint dirs per test."""
        self._no_mask_dir = os.path.join(temp_directory, "perc_no_mask")
        self._mask_dir = os.path.join(temp_directory, "perc_mask")
        os.makedirs(self._no_mask_dir, exist_ok=True)
        os.makedirs(self._mask_dir, exist_ok=True)

    def _request_no_mask(self):
        return {
            "stat": "percentile",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": self._no_mask_dir,
            "save_filepath": self._no_mask_dir,
            "percentile_list": [0.1, 0.5, 0.9],
        }

    def _request_mask(self, mask_file):
        return {
            **self._request_no_mask(),
            "checkpoint_filepath": self._mask_dir,
            "save_filepath": self._mask_dir,
            "mask": mask_file,
        }

    def test_percentile_masked_positions_are_nan(
        self, test_data, mask_file, mask_array
    ):
        """Masked (False) spatial positions must be NaN in the percentile output."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None, "Percentile computation returned None"

        values = result["pr"].values  # shape: (time, n_perc, lat, lon)
        # For each percentile slice, masked positions should be NaN
        for p_idx in range(values.shape[1]):
            perc_slice = values[0, p_idx, :, :]  # (lat, lon)
            assert np.all(
                np.isnan(perc_slice[~mask_array])
            ), f"Masked positions should be NaN for percentile index {p_idx}"

    def test_percentile_unmasked_positions_are_not_nan(
        self, test_data, mask_file, mask_array
    ):
        """Unmasked (True) spatial positions must NOT be NaN."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None

        values = result["pr"].values
        for p_idx in range(values.shape[1]):
            perc_slice = values[0, p_idx, :, :]
            assert not np.any(
                np.isnan(perc_slice[mask_array])
            ), f"Unmasked positions should not be NaN for percentile index {p_idx}"

    def test_percentile_unmasked_values_match_no_mask(
        self, test_data, mask_file, mask_array
    ):
        """Values at unmasked positions should match a run without any mask."""
        result_no_mask = _run_opa(self._request_no_mask(), test_data)
        result_mask = _run_opa(self._request_mask(mask_file), test_data)
        assert result_no_mask is not None
        assert result_mask is not None

        vals_no_mask = result_no_mask["pr"].values  # (time, n_perc, lat, lon)
        vals_mask = result_mask["pr"].values

        # Compare only at unmasked positions
        for p_idx in range(vals_no_mask.shape[1]):
            expected = vals_no_mask[0, p_idx][mask_array]
            actual = vals_mask[0, p_idx][mask_array]
            np.testing.assert_allclose(
                expected,
                actual,
                rtol=1e-12,
                atol=1e-12,
                err_msg=(
                    f"Percentile values at unmasked positions differ "
                    f"(percentile index {p_idx})"
                ),
            )

    def test_percentile_output_contains_mask_variable(
        self, test_data, mask_file, mask_array
    ):
        """Output dataset must include a 'mask' variable when a mask is used."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        assert (
            "mask" in result.data_vars
        ), "Output dataset should contain a 'mask' variable when a mask is provided"
        np.testing.assert_array_equal(
            result["mask"].values,
            mask_array,
            err_msg="mask variable in output does not match the input mask",
        )

    def test_percentile_output_without_mask_has_no_mask_variable(self, test_data):
        """Output dataset must NOT include a 'mask' variable when no mask is used."""
        result = _run_opa(self._request_no_mask(), test_data)
        assert result is not None
        assert (
            "mask" not in result.data_vars
        ), "Output dataset should not contain a 'mask' variable when no mask is provided"


# ===================================================================
# C) End-to-end tests: histogram with and without mask
# ===================================================================


class TestHistogramMask:
    """End-to-end tests for histogram computation with a mask."""

    BINS = 10
    RANGE = [0.0, 10.0]

    @pytest.fixture(autouse=True)
    def _dirs(self, temp_directory):
        self._no_mask_dir = os.path.join(temp_directory, "hist_no_mask")
        self._mask_dir = os.path.join(temp_directory, "hist_mask")
        os.makedirs(self._no_mask_dir, exist_ok=True)
        os.makedirs(self._mask_dir, exist_ok=True)

    def _request_no_mask(self):
        return {
            "stat": "histogram",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": self._no_mask_dir,
            "save_filepath": self._no_mask_dir,
            "bins": self.BINS,
            "range": self.RANGE,
        }

    def _request_mask(self, mask_file):
        return {
            **self._request_no_mask(),
            "checkpoint_filepath": self._mask_dir,
            "save_filepath": self._mask_dir,
            "mask": mask_file,
        }

    def test_histogram_masked_counts_are_zero(self, test_data, mask_file, mask_array):
        """Masked (False) spatial positions must have zero histogram counts."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        # Histogram result is a tuple: (counts_ds, edges_ds)
        counts_ds, edges_ds = result
        counts = counts_ds["pr"].values  # (time, bins, lat, lon)

        for b_idx in range(counts.shape[1]):
            bin_slice = counts[0, b_idx, :, :]  # (lat, lon)
            assert np.all(
                bin_slice[~mask_array] == 0
            ), f"Masked positions should have 0 counts in bin {b_idx}"

    def test_histogram_masked_edges_are_nan(self, test_data, mask_file, mask_array):
        """Masked (False) spatial positions must have NaN bin edges."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        _, edges_ds = result
        edges = edges_ds["pr"].values  # (time, bins+1, lat, lon)

        for e_idx in range(edges.shape[1]):
            edge_slice = edges[0, e_idx, :, :]
            assert np.all(
                np.isnan(edge_slice[~mask_array])
            ), f"Masked positions should have NaN edges at edge index {e_idx}"

    def test_histogram_unmasked_counts_are_not_all_zero(
        self, test_data, mask_file, mask_array
    ):
        """Unmasked positions must have non-zero total counts (data exists)."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        counts_ds, _ = result
        counts = counts_ds["pr"].values

        # Sum over bins axis for unmasked positions
        total_counts = counts[0].sum(axis=0)  # (lat, lon)
        assert np.all(
            total_counts[mask_array] > 0
        ), "Every unmasked position should have at least one non-zero count"

    def test_histogram_unmasked_edges_are_not_nan(
        self, test_data, mask_file, mask_array
    ):
        """Unmasked positions must have valid (non-NaN) bin edges."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        _, edges_ds = result
        edges = edges_ds["pr"].values

        for e_idx in range(edges.shape[1]):
            edge_slice = edges[0, e_idx, :, :]
            assert not np.any(
                np.isnan(edge_slice[mask_array])
            ), f"Unmasked positions should have valid edges at index {e_idx}"

    def test_histogram_unmasked_counts_match_no_mask(
        self, test_data, mask_file, mask_array
    ):
        """Histogram counts at unmasked positions should match a run without mask."""
        result_no_mask = _run_opa(self._request_no_mask(), test_data)
        result_mask = _run_opa(self._request_mask(mask_file), test_data)
        assert result_no_mask is not None
        assert result_mask is not None

        counts_no_mask = result_no_mask[0]["pr"].values  # (time, bins, lat, lon)
        counts_mask = result_mask[0]["pr"].values

        for b_idx in range(counts_no_mask.shape[1]):
            expected = counts_no_mask[0, b_idx][mask_array]
            actual = counts_mask[0, b_idx][mask_array]
            np.testing.assert_array_equal(
                expected,
                actual,
                err_msg=(
                    f"Histogram counts at unmasked positions differ (bin {b_idx})"
                ),
            )

    def test_histogram_unmasked_edges_match_no_mask(
        self, test_data, mask_file, mask_array
    ):
        """Histogram edges at unmasked positions should match a run without mask."""
        result_no_mask = _run_opa(self._request_no_mask(), test_data)
        result_mask = _run_opa(self._request_mask(mask_file), test_data)
        assert result_no_mask is not None
        assert result_mask is not None

        edges_no_mask = result_no_mask[1]["pr"].values
        edges_mask = result_mask[1]["pr"].values

        for e_idx in range(edges_no_mask.shape[1]):
            expected = edges_no_mask[0, e_idx][mask_array]
            actual = edges_mask[0, e_idx][mask_array]
            np.testing.assert_allclose(
                expected,
                actual,
                rtol=1e-12,
                atol=1e-12,
                err_msg=(
                    f"Histogram edges at unmasked positions differ (edge {e_idx})"
                ),
            )

    def test_histogram_output_contains_mask_variable(
        self, test_data, mask_file, mask_array
    ):
        """Both histogram output datasets must include a 'mask' variable."""
        result = _run_opa(self._request_mask(mask_file), test_data)
        assert result is not None
        counts_ds, edges_ds = result
        for ds, label in [(counts_ds, "counts"), (edges_ds, "edges")]:
            assert (
                "mask" in ds.data_vars
            ), f"Histogram {label} dataset should contain a 'mask' variable"
            np.testing.assert_array_equal(
                ds["mask"].values,
                mask_array,
                err_msg=f"mask variable in {label} dataset does not match input mask",
            )

    def test_histogram_output_without_mask_has_no_mask_variable(self, test_data):
        """Neither histogram output dataset should contain a 'mask' variable."""
        result = _run_opa(self._request_no_mask(), test_data)
        assert result is not None
        counts_ds, edges_ds = result
        for ds, label in [(counts_ds, "counts"), (edges_ds, "edges")]:
            assert (
                "mask" not in ds.data_vars
            ), f"Histogram {label} dataset should not contain a 'mask' variable"


# ===================================================================
# D) End-to-end tests: .nc mask gives identical results to .npy mask
# ===================================================================


class TestNetCDFMask:
    """End-to-end tests verifying that a .nc mask produces the same output as
    the equivalent .npy mask, and that coordinate mismatches are caught."""

    BINS = 10
    RANGE = [0.0, 10.0]

    @pytest.fixture(autouse=True)
    def _dirs(self, temp_directory):
        self._npy_dir = os.path.join(temp_directory, "nc_npy_ref")
        self._nc_dir = os.path.join(temp_directory, "nc_mask_dir")
        self._mismatch_dir = os.path.join(temp_directory, "nc_mismatch_dir")
        for d in (self._npy_dir, self._nc_dir, self._mismatch_dir):
            os.makedirs(d, exist_ok=True)

    # ------------------------------------------------------------------
    # Percentile
    # ------------------------------------------------------------------

    def _perc_request(self, directory, mask):
        return {
            "stat": "percentile",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": directory,
            "save_filepath": directory,
            "percentile_list": [0.1, 0.5, 0.9],
            "mask": mask,
        }

    def test_percentile_nc_mask_matches_npy_mask(
        self, test_data, mask_file, mask_file_nc
    ):
        """Percentile results with a .nc mask must equal those with the .npy mask."""
        result_npy = _run_opa(self._perc_request(self._npy_dir, mask_file), test_data)
        result_nc = _run_opa(self._perc_request(self._nc_dir, mask_file_nc), test_data)
        assert result_npy is not None
        assert result_nc is not None

        vals_npy = result_npy["pr"].values
        vals_nc = result_nc["pr"].values
        np.testing.assert_allclose(
            vals_npy,
            vals_nc,
            rtol=1e-12,
            atol=1e-12,
            err_msg="Percentile results differ between .npy and .nc mask runs",
        )

    def test_percentile_nc_mask_coordinate_mismatch_raises(
        self, test_data, temp_directory
    ):
        """A .nc mask with wrong coordinates must raise ValueError during compute."""
        # Create a mask with shifted lat coordinates
        shifted_lat = np.linspace(-40, 40, LAT_SIZE)  # different from test_data
        lon_coords = np.linspace(-50, 50, LON_SIZE)
        rng = np.random.RandomState(MASK_SEED)
        mask_array = rng.random((LAT_SIZE, LON_SIZE)) < MASK_FRACTION
        bad_nc_path = os.path.join(temp_directory, "bad_coords_mask.nc")
        xr.DataArray(
            mask_array,
            dims=["lat", "lon"],
            coords={"lat": shifted_lat, "lon": lon_coords},
            name="mask",
        ).to_dataset(name="mask").to_netcdf(bad_nc_path)

        with pytest.raises(ValueError, match="do not match"):
            _run_opa(self._perc_request(self._mismatch_dir, bad_nc_path), test_data)

    # ------------------------------------------------------------------
    # Histogram
    # ------------------------------------------------------------------

    def _hist_request(self, directory, mask):
        return {
            "stat": "histogram",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": directory,
            "save_filepath": directory,
            "bins": self.BINS,
            "range": self.RANGE,
            "mask": mask,
        }

    def test_histogram_nc_mask_matches_npy_mask(
        self, test_data, mask_file, mask_file_nc
    ):
        """Histogram results with a .nc mask must equal those with the .npy mask."""
        npy_dir = os.path.join(self._npy_dir, "hist")
        nc_dir = os.path.join(self._nc_dir, "hist")
        os.makedirs(npy_dir, exist_ok=True)
        os.makedirs(nc_dir, exist_ok=True)

        result_npy = _run_opa(self._hist_request(npy_dir, mask_file), test_data)
        result_nc = _run_opa(self._hist_request(nc_dir, mask_file_nc), test_data)
        assert result_npy is not None
        assert result_nc is not None

        counts_npy = result_npy[0]["pr"].values
        counts_nc = result_nc[0]["pr"].values
        np.testing.assert_array_equal(
            counts_npy,
            counts_nc,
            err_msg="Histogram counts differ between .npy and .nc mask runs",
        )

        edges_npy = result_npy[1]["pr"].values
        edges_nc = result_nc[1]["pr"].values
        np.testing.assert_allclose(
            edges_npy,
            edges_nc,
            rtol=1e-12,
            atol=1e-12,
            err_msg="Histogram edges differ between .npy and .nc mask runs",
        )


# ===================================================================
# E) Singleton non-time spatial dimensions (e.g. height=1)
# ===================================================================


@pytest.fixture(scope="module")
def test_data_4d(test_data):
    """Same data as ``test_data`` but with an extra singleton ``height`` dimension.

    Shape: (time, height=1, lat, lon).  Since height=1 the values are
    identical to those in ``test_data``; only the array rank differs.
    """
    da_3d = test_data["pr"]
    da_4d = da_3d.expand_dims(dim={"height": 1}, axis=1)
    return da_4d.to_dataset(name="pr")


@pytest.fixture(scope="module")
def test_data_4d_height2(test_data):
    """Data with a NON-singleton height dimension (height=2).

    Used to verify that the leniency does NOT apply when the extra
    dimension has more than one element.
    """
    da_3d = test_data["pr"]
    # Stack two copies along a new 'height' axis → height=2
    da_4d = xr.concat([da_3d, da_3d * 2], dim="height").transpose(
        "time", "height", "lat", "lon"
    )
    return da_4d.to_dataset(name="pr")


class TestSingletonHeightDim:
    """Tests for transparent handling of singleton non-time spatial dimensions.

    When incoming data carries an extra dimension of size 1 (e.g. height)
    that is not represented in the mask, the computation should:
      * not raise a ValueError,
      * apply the mask correctly,
      * produce results numerically identical to 3-D data.

    Tests also verify that the leniency does NOT extend to non-singleton
    extra dimensions or genuine lat/lon size mismatches.
    """

    BINS = 10
    RANGE = [0.0, 10.0]

    @pytest.fixture(autouse=True)
    def _dirs(self, temp_directory):
        """Create isolated checkpoint directories for each test."""
        base = os.path.join(temp_directory, "singleton")
        self._dir_3d = os.path.join(base, "3d")
        self._dir_4d_npy = os.path.join(base, "4d_npy")
        self._dir_4d_nc = os.path.join(base, "4d_nc")
        self._dir_4d_hist = os.path.join(base, "4d_hist")
        self._dir_4d_hist_nc = os.path.join(base, "4d_hist_nc")
        self._dir_mismatch_nonsing = os.path.join(base, "mismatch_nonsing")
        self._dir_mismatch_latlon = os.path.join(base, "mismatch_latlon")
        for d in (
            self._dir_3d,
            self._dir_4d_npy,
            self._dir_4d_nc,
            self._dir_4d_hist,
            self._dir_4d_hist_nc,
            self._dir_mismatch_nonsing,
            self._dir_mismatch_latlon,
        ):
            os.makedirs(d, exist_ok=True)

    # ------------------------------------------------------------------
    # Helper request builders
    # ------------------------------------------------------------------

    def _perc_request(self, directory, mask=None):
        req = {
            "stat": "percentile",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": directory,
            "save_filepath": directory,
            "percentile_list": [0.1, 0.5, 0.9],
        }
        if mask is not None:
            req["mask"] = mask
        return req

    def _hist_request(self, directory, mask=None):
        req = {
            "stat": "histogram",
            "stat_freq": "daily",
            "output_freq": "daily",
            "time_step": 60,
            "variable": "pr",
            "save": False,
            "checkpoint": True,
            "checkpoint_filepath": directory,
            "save_filepath": directory,
            "bins": self.BINS,
            "range": self.RANGE,
        }
        if mask is not None:
            req["mask"] = mask
        return req

    # ------------------------------------------------------------------
    # Shape-check leniency: no error for singleton extra dims
    # ------------------------------------------------------------------

    def test_4d_with_npy_mask_does_not_raise(self, test_data_4d, mask_file):
        """4-D data (height=1) with a .npy mask must complete without error."""
        result = _run_opa(self._perc_request(self._dir_4d_npy, mask_file), test_data_4d)
        assert result is not None

    def test_4d_with_nc_mask_does_not_raise(self, test_data_4d, mask_file_nc):
        """4-D data (height=1) with a .nc mask must complete without error."""
        result = _run_opa(
            self._perc_request(self._dir_4d_nc, mask_file_nc), test_data_4d
        )
        assert result is not None

    # ------------------------------------------------------------------
    # .npy mask DataArray has correct (lat, lon) dims — no height dim
    # ------------------------------------------------------------------

    def test_npy_mask_dataarray_excludes_singleton_height_dim(
        self, test_data_4d, mask_file
    ):
        """After initialisation with 4-D data, the .npy mask DataArray must
        have dims (lat, lon) — the singleton height dim must be excluded."""
        opa = Opa(
            self._perc_request(self._dir_4d_npy, mask_file), keep_checkpoints=False
        )
        opa.compute(test_data_4d)
        mask_da = opa.dataset_info.mask
        assert mask_da is not None, "Mask DataArray should be set after compute"
        assert (
            "height" not in mask_da.dims
        ), f"Singleton 'height' dimension must not appear in mask dims: {mask_da.dims}"
        assert set(mask_da.dims) == {
            "lat",
            "lon",
        }, f"Mask DataArray should only have lat/lon dims, got: {mask_da.dims}"

    # ------------------------------------------------------------------
    # Masking correctness: masked/unmasked positions
    # ------------------------------------------------------------------

    def test_4d_percentile_masked_positions_are_nan(
        self, test_data_4d, mask_file, mask_array
    ):
        """Masked (False) positions in 4-D percentile output must be NaN."""
        result = _run_opa(self._perc_request(self._dir_4d_npy, mask_file), test_data_4d)
        assert result is not None
        values = result["pr"].values  # (time, n_perc, height=1, lat, lon)
        # Squeeze height so we get (time, n_perc, lat, lon) for easy indexing
        values = values.squeeze()
        for p_idx in range(values.shape[-3] if values.ndim == 4 else values.shape[0]):
            idx = (p_idx,) if values.ndim == 3 else (0, p_idx)
            perc_slice = values[idx]  # (lat, lon)
            assert np.all(
                np.isnan(perc_slice[~mask_array])
            ), f"Masked positions should be NaN for percentile index {p_idx}"

    def test_4d_histogram_masked_counts_are_zero(
        self, test_data_4d, mask_file, mask_array
    ):
        """Masked (False) positions in 4-D histogram output must have zero counts."""
        result = _run_opa(
            self._hist_request(self._dir_4d_hist, mask_file), test_data_4d
        )
        assert result is not None
        counts_ds, _ = result
        counts = counts_ds["pr"].values.squeeze()  # squeeze height if present
        for b_idx in range(counts.shape[-3] if counts.ndim == 4 else counts.shape[0]):
            idx = (b_idx,) if counts.ndim == 3 else (0, b_idx)
            bin_slice = counts[idx]  # (lat, lon)
            assert np.all(
                bin_slice[~mask_array] == 0
            ), f"Masked positions should have 0 counts in bin {b_idx}"

    # ------------------------------------------------------------------
    # Numerical equivalence: 4-D (height=1) == 3-D
    # ------------------------------------------------------------------

    def test_4d_percentile_matches_3d(
        self, test_data, test_data_4d, mask_file, mask_array
    ):
        """Percentile values from 4-D data (height=1) must equal those from 3-D data."""
        result_3d = _run_opa(self._perc_request(self._dir_3d, mask_file), test_data)
        result_4d = _run_opa(
            self._perc_request(self._dir_4d_npy, mask_file), test_data_4d
        )
        assert result_3d is not None
        assert result_4d is not None

        vals_3d = result_3d["pr"].values  # (time, n_perc, lat, lon)
        vals_4d = result_4d["pr"].values.squeeze()  # squeeze height dim

        np.testing.assert_allclose(
            vals_3d,
            vals_4d,
            rtol=1e-12,
            atol=1e-12,
            err_msg="Percentile results differ between 3-D and 4-D (height=1) runs",
        )

    def test_4d_histogram_matches_3d(
        self, test_data, test_data_4d, mask_file, mask_array
    ):
        """Histogram counts/edges from 4-D data (height=1) must equal those from 3-D."""
        result_3d = _run_opa(self._hist_request(self._dir_3d, mask_file), test_data)
        result_4d = _run_opa(
            self._hist_request(self._dir_4d_hist, mask_file), test_data_4d
        )
        assert result_3d is not None
        assert result_4d is not None

        counts_3d = result_3d[0]["pr"].values
        counts_4d = result_4d[0]["pr"].values.squeeze()
        np.testing.assert_array_equal(
            counts_3d,
            counts_4d,
            err_msg="Histogram counts differ between 3-D and 4-D (height=1) runs",
        )

        edges_3d = result_3d[1]["pr"].values
        edges_4d = result_4d[1]["pr"].values.squeeze()
        np.testing.assert_allclose(
            edges_3d,
            edges_4d,
            rtol=1e-12,
            atol=1e-12,
            err_msg="Histogram edges differ between 3-D and 4-D (height=1) runs",
        )

    # ------------------------------------------------------------------
    # Error preservation: the leniency must NOT swallow genuine mismatches
    # ------------------------------------------------------------------

    def test_non_singleton_extra_dim_still_raises(
        self, test_data_4d_height2, mask_file
    ):
        """Data with a non-singleton height=2 dimension must still raise ValueError."""
        with pytest.raises(ValueError, match="does not match required spacial shape"):
            _run_opa(
                self._perc_request(self._dir_mismatch_nonsing, mask_file),
                test_data_4d_height2,
            )

    def test_lat_lon_size_mismatch_still_raises(self, temp_directory, mask_file):
        """Data with a different lat size must still raise ValueError."""
        # Build data with lat_size+2 (genuinely wrong grid)
        wrong_lat = LAT_SIZE + 2
        rng = np.random.RandomState(999)
        data = rng.random((TIME_STEPS, wrong_lat, LON_SIZE))
        time_coords = pd.date_range("2021-01-01", periods=TIME_STEPS, freq="h")
        lat_coords = np.linspace(-30, 30, wrong_lat)
        lon_coords = np.linspace(-50, 50, LON_SIZE)
        wrong_ds = xr.Dataset(
            {
                "pr": xr.DataArray(
                    data,
                    dims=["time", "lat", "lon"],
                    coords={
                        "time": time_coords,
                        "lat": lat_coords,
                        "lon": lon_coords,
                    },
                )
            }
        )
        with pytest.raises(ValueError):
            _run_opa(self._perc_request(self._dir_mismatch_latlon, mask_file), wrong_ds)
