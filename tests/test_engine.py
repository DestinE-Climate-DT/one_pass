"""Unit tests for OpaComputeEngine pipeline stages.

Each test uses a lightweight stub (plain object or MagicMock) instead of
constructing a full Opa instance, verifying that the pipeline stages work
correctly in isolation.
"""

import logging
import os
import pickle
import tempfile
from unittest.mock import MagicMock, patch, call

import numpy as np
import pytest
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.engine import OpaComputeEngine, data_source_to_data_array
from one_pass.options import StatKey


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_logger() -> logging.Logger:
    logger = logging.getLogger("test_engine")
    logger.setLevel(logging.DEBUG)
    return logger


def _make_data_array(n_time: int = 3) -> xr.DataArray:
    """Minimal DataArray with a time dimension (numpy datetime64, pandas-compatible)."""
    times = np.array(
        ["2000-01-01", "2000-01-02", "2000-01-03"], dtype="datetime64[ns]"
    )[:n_time]
    data = np.ones((n_time, 2, 2))
    return xr.DataArray(data, dims=["time", "y", "x"], coords={"time": times})


def _make_request_stub(stat: StatKey = StatKey.MEAN, save: bool = False) -> MagicMock:
    req = MagicMock()
    req.stat = stat
    req.save = save
    req.bias_adjust = False
    req.checkpoint = False
    req.stat_freq = MagicMock()
    req.stat_freq.value = "daily"
    req.variable = "pr"
    req.save_filepath = "/tmp"
    req.time_step = 60
    req.stat_freq = MagicMock()
    return req


def _make_engine(
    stat: StatKey = StatKey.MEAN,
    save: bool = False,
    time_stub: MagicMock = None,
    statistics_stub: MagicMock = None,
) -> OpaComputeEngine:
    """Build an engine with fully mocked subsystems."""
    request = _make_request_stub(stat=stat, save=save)

    if time_stub is None:
        time_stub = MagicMock()
        time_stub.initialized = False
        time_stub.finalized = False
        time_stub.continuous = False
        time_stub.cur_statistics = 0
        time_stub.num_statistics = 1

    if statistics_stub is None:
        statistics_stub = MagicMock()
        statistics_stub.initialized = False

    engine = OpaComputeEngine(
        request=request,
        time=time_stub,
        statistics=statistics_stub,
        stat_computer=MagicMock(),
        dataset_info=DatasetInfo(),
        workers=1,
        logger=_make_logger(),
        as_float32=False,
        keep_checkpoints=False,
    )
    return engine


# ---------------------------------------------------------------------------
# data_source_to_data_array
# ---------------------------------------------------------------------------


def test_data_source_to_data_array_from_dataset():
    """Extracting from a Dataset populates dataset_attr and datavar_attr."""
    da = _make_data_array()
    da.attrs = {"units": "kg/m2"}
    ds = xr.Dataset({"pr": da}, attrs={"source": "model"})

    info = DatasetInfo()
    result = data_source_to_data_array(ds, "pr", info)

    assert isinstance(result, xr.DataArray)
    assert info.dataset_attr == {"source": "model"}
    assert info.datavar_attr == {"units": "kg/m2"}


def test_data_source_to_data_array_renames_unnamed_data_array():
    """Unnamed DataArray inputs are renamed to match the request variable."""
    da = _make_data_array()
    assert da.name is None

    info = DatasetInfo()
    result = data_source_to_data_array(da, "pr", info)

    assert result.name == "pr"


def test_data_source_to_data_array_from_data_array():
    """Passing a DataArray copies variable attrs; dataset_attr stays empty (no Dataset)."""
    da = _make_data_array()
    da.attrs = {"units": "mm/day"}
    da = da.rename("pr")

    info = DatasetInfo()
    result = data_source_to_data_array(da, "pr", info)

    assert result is da
    assert info.datavar_attr == {"units": "mm/day"}
    # When the input is a DataArray there is no dataset-level metadata to
    # capture, so dataset_attr remains the default empty dict.
    assert info.dataset_attr == {}


def test_data_source_to_data_array_preserves_existing_dataset_attr():
    """On recursive calls the existing dataset_attr is not overwritten."""
    da = _make_data_array()
    da.attrs = {"new": "attr"}

    info = DatasetInfo()
    info.dataset_attr = {"original": "attr"}  # already populated

    data_source_to_data_array(da, "pr", info)

    assert info.dataset_attr == {"original": "attr"}


def test_data_source_to_data_array_missing_variable_raises():
    ds = xr.Dataset({"other": _make_data_array()})
    with pytest.raises(ValueError, match="Unable to extract variable"):
        data_source_to_data_array(ds, "pr", DatasetInfo())


# ---------------------------------------------------------------------------
# _preprocess: RAW stat
# ---------------------------------------------------------------------------


def test_preprocess_raw_stat_returns_early():
    """RAW stat short-circuits before time/statistics are accessed."""
    engine = _make_engine(stat=StatKey.RAW)
    # Attach a sentinel return value to check_raw so we can verify it was called
    sentinel = xr.DataArray(np.zeros((1,)), dims=["time"])

    with patch("one_pass.engine.check_raw", return_value=sentinel) as mock_check_raw:
        da = _make_data_array()
        abort, result, carryover = engine._preprocess(da)

    assert abort is True
    assert result is sentinel
    assert carryover is None
    mock_check_raw.assert_called_once()


# ---------------------------------------------------------------------------
# _preprocess: already-seen data
# ---------------------------------------------------------------------------


def test_preprocess_already_seen_aborts():
    """When validate signals already_seen, _preprocess returns (True, data, None)."""
    da = _make_data_array()
    engine = _make_engine()

    with patch("one_pass.engine.validate", return_value=(da, True, False)):
        abort, returned_data, carryover = engine._preprocess(da)

    assert abort is True
    assert returned_data is da
    assert carryover is None


# ---------------------------------------------------------------------------
# _preprocess: no valid start point
# ---------------------------------------------------------------------------


def test_preprocess_no_valid_start_skips():
    """When no valid start is found and time is uninitialised, skip the data."""
    da = _make_data_array()
    engine = _make_engine()
    engine.time.initialized = False

    with patch("one_pass.engine.validate", return_value=(da, False, False)):
        abort, returned_data, carryover = engine._preprocess(da)

    assert abort is True
    assert returned_data is None
    assert carryover is None


# ---------------------------------------------------------------------------
# _preprocess: normal path — initialization
# ---------------------------------------------------------------------------


def test_preprocess_initializes_time_and_stats():
    """_preprocess calls OpaTime.initialize and OpaStatistics.initialize exactly once."""
    da = _make_data_array(n_time=2)

    time_mock = MagicMock()
    time_mock.initialized = False
    time_mock.finalized = False
    time_mock.continuous = False
    time_mock.cur_statistics = 0
    time_mock.num_statistics = 1

    stats_mock = MagicMock()
    stats_mock.initialized = False
    from one_pass.statistics.opa_statistics import StatisticsInitResult

    stats_mock.initialize.return_value = StatisticsInitResult(
        shape=(2, 2), size=4, filename="test_file"
    )

    engine = _make_engine(time_stub=time_mock, statistics_stub=stats_mock)

    current_chunk = _make_data_array(n_time=1)
    with (
        patch("one_pass.engine.validate", return_value=(da, False, True)),
        patch("one_pass.engine.split", return_value=(current_chunk, None)),
    ):
        abort, current, carryover = engine._preprocess(da)

    assert abort is False
    time_mock.initialize.assert_called_once()
    stats_mock.initialize.assert_called_once()
    assert engine.dataset_info.spacial_shape == (2, 2)
    assert engine.dataset_info.spacial_size == 4
    assert engine.dataset_info.filename == "test_file"


# ---------------------------------------------------------------------------
# _rotate
# ---------------------------------------------------------------------------


def test_rotate_calls_add_final_and_increments_cur_statistics():
    """_rotate calls statistics.add_final and increments time.cur_statistics."""
    engine = _make_engine()
    engine.time.cur_statistics = 0
    engine.time.num_statistics = 1
    engine.time.finalized = False
    engine.statistics.add_final.return_value = True

    ds_mock = MagicMock(spec=xr.Dataset)

    with (
        patch("one_pass.engine.update_attributes"),
        patch("one_pass.engine.create_dataset", return_value=ds_mock),
    ):
        engine._rotate(_make_data_array())

    engine.statistics.add_final.assert_called_once()
    assert engine.time.cur_statistics == 1


def test_rotate_does_not_increment_when_add_final_returns_false():
    """_rotate does not increment cur_statistics when add_final returns False."""
    engine = _make_engine()
    engine.time.cur_statistics = 0
    engine.time.finalized = False
    engine.statistics.add_final.return_value = False

    with (
        patch("one_pass.engine.update_attributes"),
        patch("one_pass.engine.create_dataset", return_value=MagicMock()),
    ):
        engine._rotate(_make_data_array())

    assert engine.time.cur_statistics == 0


def test_rotate_calls_remove_checkpoints_when_mp_configured():
    """_rotate calls remove_checkpoints for MP (workers > 1) when finalized."""
    engine = _make_engine()
    engine.workers = 2
    engine.time.finalized = True
    engine.time.cur_statistics = 0
    engine.statistics.add_final.return_value = True
    engine.statistics.get_final.return_value = MagicMock()

    with (
        patch("one_pass.engine.update_attributes"),
        patch("one_pass.engine.create_dataset", return_value=MagicMock()),
        patch("one_pass.engine.MPI_LAUNCHED", False),
        patch("one_pass.engine.remove_checkpoints") as mock_remove,
    ):
        engine._rotate(_make_data_array())

    mock_remove.assert_called()


# ---------------------------------------------------------------------------
# _done
# ---------------------------------------------------------------------------


def test_done_checkpoints_when_continuous_and_not_finalized():
    """_done triggers a checkpoint for continuous stats while not yet finalized."""
    engine = _make_engine()
    engine.request.checkpoint = True
    engine.time.continuous = True
    engine.time.finalized = False

    with patch.object(engine, "checkpoint") as mock_ckpt:
        engine._done()

    mock_ckpt.assert_called_once()


def test_done_does_not_checkpoint_when_finalized_and_not_continuous():
    """_done skips checkpointing when the period is already finalized."""
    engine = _make_engine()
    engine.request.checkpoint = True
    engine.time.continuous = False
    engine.time.finalized = True
    engine._result = MagicMock()

    with patch.object(engine, "checkpoint") as mock_ckpt:
        engine._done()

    mock_ckpt.assert_not_called()


def test_done_returns_result_when_finalized():
    """_done returns the buffered result when the period is finalized."""
    engine = _make_engine()
    engine.request.checkpoint = False
    engine.time.finalized = True
    sentinel = MagicMock()
    engine._result = sentinel

    result = engine._done()

    assert result is sentinel


def test_done_returns_none_when_not_finalized_and_not_histogram():
    """_done returns None when not finalized and stat is not HISTOGRAM."""
    engine = _make_engine(stat=StatKey.MEAN)
    engine.request.checkpoint = False
    engine.time.continuous = False
    engine.time.finalized = False

    result = engine._done()

    assert result is None


def test_done_returns_none_tuple_when_not_finalized_and_histogram():
    """_done returns (None, None) when not finalized and stat is HISTOGRAM."""
    engine = _make_engine(stat=StatKey.HISTOGRAM)
    engine.request.checkpoint = False
    engine.time.continuous = False
    engine.time.finalized = False

    result = engine._done()

    assert result == (None, None)


# ---------------------------------------------------------------------------
# checkpoint
# ---------------------------------------------------------------------------


def _make_picklable_engine(tmp_path) -> OpaComputeEngine:
    """Build an engine whose subsystems are real (picklable) objects."""
    from one_pass.request import Request
    from one_pass.time.opa_time import OpaTime
    from one_pass.statistics.opa_statistics import OpaStatistics
    from one_pass.statistics.computers import make_stat_computer

    request_dict = {
        "stat": "mean",
        "stat_freq": "daily",
        "output_freq": "monthly",
        "time_step": 60,
        "variable": "pr",
        "save": False,
        "checkpoint": True,
        "checkpoint_filepath": str(tmp_path),
    }
    logger = _make_logger()
    request = Request.parse(request_dict, logger)
    return OpaComputeEngine(
        request=request,
        time=OpaTime(request, logger),
        statistics=OpaStatistics(logger),
        stat_computer=make_stat_computer(request),
        dataset_info=DatasetInfo(),
        workers=1,
        logger=logger,
        as_float32=False,
        keep_checkpoints=False,
    )


def test_checkpoint_raises_when_disabled():
    engine = _make_engine()
    engine.request.checkpoint = False

    with pytest.raises(ValueError, match="checkpoint was set to False"):
        engine.checkpoint()


def test_checkpoint_writes_to_default_path(tmp_path):
    """checkpoint() pickles the engine to request.checkpoint_file."""
    engine = _make_picklable_engine(tmp_path)
    expected_path = engine.request.checkpoint_file

    engine.checkpoint()

    assert os.path.exists(expected_path)
    with open(expected_path, "rb") as f:
        loaded = pickle.load(f)
    assert isinstance(loaded, OpaComputeEngine)


def test_checkpoint_writes_to_custom_directory(tmp_path):
    """checkpoint(directory=...) uses the custom directory."""
    engine = _make_picklable_engine(tmp_path)
    custom_dir = tmp_path / "custom"
    custom_dir.mkdir()

    engine.checkpoint(directory=str(custom_dir))

    expected = custom_dir / engine.request.checkpoint_name
    assert expected.exists()
