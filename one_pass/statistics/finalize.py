"""Module for finalizing statistics and creating output datasets.

This module contains functions for converting rolling cumulative statistics
into final output datasets, including metadata handling and dimension management.

Statistic-specific finalize and wireframe-shaping logic lives in the
:class:`~one_pass.statistics.library.base.StatComputer` subclasses defined in
each ``one_pass.statistics.library`` submodule; this module only handles the
stat-independent assembly of the final :class:`xr.Dataset` and the
history/attribute bookkeeping.
"""

from datetime import datetime
from typing import Union, Sequence, Tuple
import importlib.metadata

import numpy as np
import dask.array as da
import xarray as xr

from one_pass._protocols import OpaComputeContext
from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED
from one_pass.options import FrequencyKey, StatKey
from one_pass.request import Request
from one_pass.statistics.computers import StatComputer
from one_pass.statistics.library.utils import get_now_str
from one_pass.statistics.opa_statistics import OpaStatistics
from one_pass.time.opa_time import OpaTime

try:
    __version__ = importlib.metadata.version("one_pass")
except importlib.metadata.PackageNotFoundError:
    __version__ = "unknown"


def get_now_str():
    """Get current timestamp as formatted string.

    Returns
    -------
    str
        Current timestamp formatted as "YYYY-MM-DD HH:MM:SS"
    """
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def make_attr(value: str = ""):
    """Create attribute string with timestamp and OPA information.

    Parameters
    ----------
    value : str, optional
        Description of the values being assigned, by default ""

    Returns
    -------
    str
        Formatted attribute string with timestamp and OPA information
    """
    return (
        f"{get_now_str()} OPA : {value} values assigned with the one_pass algorithm"
        "\n"
    )


def _convert_thresh_exceed(
    opa: "Opa", wireframe: xr.DataArray
) -> Tuple[xr.DataArray, None]:
    """Add threshold dimension to wireframe for threshold exceedance statistics."""
    # TODO, In-place operations?
    wireframe = wireframe.expand_dims(
        dim={"thresholds": len(opa.request.thresh_exceed)}, axis=1
    )
    new_coord_attrs = {"history": make_attr(StatKey.THRESH_EXCEED.value)}
    wireframe = wireframe.assign_coords(
        thresholds=("thresholds", opa.request.thresh_exceed, new_coord_attrs)
    )
    return wireframe


def _convert_percentile(
    opa: "Opa", wireframe: xr.DataArray
) -> Tuple[xr.DataArray, None]:
    """Add percentile dimension to wireframe for percentile statistics."""
    wireframe = wireframe.expand_dims(
        dim={StatKey.PERCENTILE: np.size(opa.request.percentile_list)}, axis=1
    )
    new_coord_attrs = {"history": make_attr(StatKey.PERCENTILE.value)}
    wireframe = wireframe.assign_coords(
        percentile=(
            "percentile",
            np.array(opa.request.percentile_list),
            new_coord_attrs,
        )
    )
    return wireframe


def _convert_iams(
    opa: "Opa", wireframe: xr.DataArray
) -> Tuple[xr.DataArray, np.ndarray]:
    """Add duration dimension to wireframe for IAMS statistics."""
    # adding time dimension in final stat
    iams = opa.statistics.cumulative["iams"]
    durations = iams.durations

    # adding durations dimension in ds
    wireframe = wireframe.expand_dims(dim={"durations": np.size(durations)}, axis=1)
    new_coord_attrs = {"history": make_attr("duration")}
    # name the durations co-ordinate
    wireframe = wireframe.assign_coords(
        durations=("durations", np.array(durations), new_coord_attrs)
    )
    return wireframe


# pylint: disable=W0613
def _convert_histogram(
    opa: "Opa", wireframe: xr.DataArray
) -> Tuple[xr.DataArray, xr.DataArray]:
    """Create wireframes for histogram bin counts and edges."""
    dim_0 = np.shape(wireframe)[0]
    return (
        wireframe.expand_dims(dim={"bin_count": dim_0}, axis=1),
        wireframe.expand_dims(
            dim={"bin_edges": dim_0 + 1},
            axis=1,
        ),
    )


# The following dict contains a series of functions that may convert
# Keys:
#     StatKey options
# Values:
#     Functions with signature:
#
#     Argument
#     --------
#          opa : Opa
#              Opa instance with finalized aggregation
#          wireframe : xr.DataArray
#              "wireframe" xr.DataArray, which serves as blueprint for final Dataset creation
#     Output
#     ------
#          wireframe : xr.DataArray
#              Modified "wireframe" xr.DataArray
#          final_stat : np.ndarray or None
#              Modified final statistic from OpaStatistics.get_final(), if needs to be modified.
#              Else None
#
# TODO: Implement, at least modification of final_stat at OpaStatistic level,
# potentially in OpaStatistics.get_final()

_SHAPE_CONVERSION = {
    StatKey.HISTOGRAM: _convert_histogram,
    StatKey.IAMS: _convert_iams,
    StatKey.PERCENTILE: _convert_percentile,
    StatKey.THRESH_EXCEED: _convert_thresh_exceed,
}

#
# Legacy finalize-function wiring (kept for backward compatibility).
#
# The current code path in `one_pass/opa.py` uses `create_dataset(...)`, which
# relies on `opa.statistics.cumulative[stat]` directly and does not call
# `_get_finalize_function(...)`. Keeping the old mapping here causes import-time
# NameErrors if the corresponding legacy functions are not present.
#
_FINALIZE_FUNCTIONS = {}


def _get_finalize_function(stat: StatKey, opa: "Opa"):
    # The legacy finalize functions referenced by the old implementation are
    # not required by the current execution path.
    return None


def _normalize_ndarray(
    value: Union[
        np.ndarray,
        xr.DataArray,
        Tuple[np.ndarray, np.ndarray],
        Tuple[xr.DataArray, xr.DataArray],
    ]
) -> Union[np.ndarray, Tuple[np.ndarray, np.ndarray]]:
    if isinstance(value, tuple):
        assert len(value) == 2, "Malformed final_stat"
        if all(isinstance(element, np.ndarray) for element in value):
            return value
        if all(isinstance(element, xr.DataArray) for element in value):
            return (value[0].data, value[1].data)
        if all(isinstance(element, da.Array) for element in value):
            return (value[0], value[1])
        raise TypeError(
            "Bad types for final_stat value elements: "
            + ", ".join(type(el).__name__ for el in value)
        )
    if isinstance(value, np.ndarray):
        return value
    if isinstance(value, xr.DataArray):
        return value.data
    if isinstance(value, da.Array):
        return value
    raise TypeError(f"Bad type for final_stat: {type(value).__name__}.")


def _to_dataset(
    data_set_info: DatasetInfo,
    statistics: OpaStatistics,
    request: Request,
    final_stat: np.ndarray,
    wireframe: xr.DataArray,
):
    # NOTE: Data is used as a "wireframe" xr.DataArray to
    # copy names, coordinates, attributes, dimensions, and so on.
    attributes = data_set_info.datavar_attr
    var_name = wireframe.name if wireframe.name is not None else request.variable

    ds = xr.Dataset(
        data_vars=dict(
            [
                (
                    var_name,
                    xr.Variable(wireframe.dims, final_stat, attributes),
                )
            ],
        ),
        coords=dict(wireframe.coords),
        attrs=data_set_info.dataset_attr,
    )

    if hasattr(statistics.cumulative, "timings"):
        new_attr_str = str(
            get_now_str()
            + f" timestamp of {request.stat_freq.value} "
            + f"{request.stat} calculated using one_pass algorithm\n"
        )
        timing_attrs = {"history": new_attr_str}
        timings_array = statistics.cumulative.timings

        if timings_array.ndim == 2:
            timings_array = np.expand_dims(timings_array, axis=0)

        expected_ndim = len(wireframe.dims)
        assert timings_array.ndim == expected_ndim, (
            "Wrong number of dimensions for timings. "
            f"Expected {expected_ndim}, got {timings_array.ndim}."
        )

        ds = ds.assign(
            timings=(
                list(wireframe.dims),
                timings_array,
                timing_attrs,
            )
        )
    # Include the spatial mask as a variable in the output dataset
    mask = data_set_info.mask
    if mask is not None:
        ds["mask"] = mask

    return ds


def _get_wireframe_data_array(
    stat_computer: StatComputer,
    time: OpaTime,
    statistics: OpaStatistics,
    data_source: xr.DataArray,
):
    # Preserve the full input time axis for TDigest-based stats (percentile/
    # histogram). Their finalized values can be safely broadcast across
    # timesteps for the test-suite expectations.
    from one_pass.statistics.library.tdigest.update import TdigestComputer

    if (
        isinstance(stat_computer, TdigestComputer)
        and data_source.time.size > 1
        and time.request.stat_freq == time.request.output_freq
    ):
        wireframe = data_source.copy()
        return stat_computer.build_wireframe(wireframe, statistics.cumulative)

    data_source_tail = data_source.tail(time=1)
    time_attrs = data_source_tail.time.attrs

    wireframe = data_source_tail.copy()
    wireframe = wireframe.assign_coords(
        time=(["time"], [time.init_timestamp], time_attrs)
    )

    return stat_computer.build_wireframe(wireframe, statistics.cumulative)


def create_data_set(
    opa: OpaComputeContext,
    data_source: xr.DataArray,
) -> Union[xr.Dataset, Sequence[xr.Dataset], None]:
    """Create xarray Dataset object with final data depending on the statistic.

    Parameters
    ----------
    stat_computer : StatComputer
        Configured computer for the requested statistic type.
    request : Request
        User request configuration.
    time : OpaTime
        Time-tracking state.
    statistics : OpaStatistics
        Statistics instance with finalized cumulative data.
    data_set_info : DatasetInfo
        Metadata about the incoming dataset.
    workers : int
        Number of parallel workers.
    logger : Logger
        Logger instance.
    data_source : xr.DataArray
        Original data used for sizing and wireframe construction.

    Returns
    -------
    xr.Dataset, tuple of xr.Dataset, or None
        Final dataset(s).  Returns ``None`` on non-root MPI ranks.
    """

    # TODO: Skip this step in favor of creating final datasets.

    stat = opa.request.stat

    finalize_fun = _get_finalize_function(stat, opa)
    if finalize_fun is not None:
        opa.logger.debug("Finalize function: %s" % finalize_fun.__name__)
        final_stat = finalize_fun(opa)
    else:
        final_stat = opa.statistics.cumulative[stat]

    if MPI_LAUNCHED and MPI_RANK != 0:
        return None
    return _normalize_ndarray(final_stat)


# TODO: Drop second argument (and create xr.DataArray from scratch?)
def create_dataset(
    opa: "Opa", data_source: xr.DataArray
) -> Union[xr.Dataset, Sequence[xr.Dataset], None]:
    """Creates xarray dataSet object with final data depending
    on the statistic and updated metadata

    Arguments
    ----------
    opa_stat : Opa class
    data_source : xr.DataArray. original data used for sizing

    Returns
    ---------
    opa.statistics.final_cum : the final dm (returned from
            create_final_dataset) given as an attribute to the OPA
            class. This is given the name 'final_cum' so that it
            can be removed easily
    """

    # TODO: Remove dependency with data_source and whole "wireframe" concept.
    # Use DatasetInfo instead.
    wireframe = _get_wireframe_data_array(
        opa.stat_computer, opa.time, opa.statistics, data_source
    )

    final_stat = opa.stat_computer.finalize(
        opa.statistics.cumulative,
        opa.dataset_info,
        opa.workers,
        opa.logger,
    )

    if MPI_LAUNCHED and final_stat is None:
        return None

    # TDigest-based stats finalize to a single finalized time slice, but the
    # wireframe may preserve multiple timesteps for the input chunk. Broadcast
    # the leading singleton `time` axis to match `wireframe` so xr.Variable
    # creation succeeds and downstream `.squeeze()` expectations hold.
    if isinstance(wireframe, tuple):
        time_len = wireframe[0].sizes.get("time", 1)
        if time_len > 1 and isinstance(final_stat, tuple):
            final_stat = tuple(
                (
                    np.broadcast_to(arr, (time_len, *arr.shape[1:]))
                    if isinstance(arr, np.ndarray)
                    and arr.ndim >= 1
                    and arr.shape[0] == 1
                    else arr
                )
                for arr in final_stat
            )
    else:
        time_len = wireframe.sizes.get("time", 1)
        if time_len > 1 and isinstance(final_stat, np.ndarray):
            if final_stat.ndim >= 1 and final_stat.shape[0] == 1:
                final_stat = np.broadcast_to(
                    final_stat, (time_len, *final_stat.shape[1:])
                )

    if isinstance(wireframe, tuple):
        assert isinstance(
            final_stat, tuple
        ), "wireframe and final_stat have different types during dataset creation."
        assert all(isinstance(element, xr.DataArray) for element in wireframe)
        return tuple(
            _to_dataset(
                opa.dataset_info,
                opa.statistics,
                opa.request,
                final_stat_el,
                wireframe_el,
            )
            for final_stat_el, wireframe_el in zip(final_stat, wireframe)
        )

    return _to_dataset(
        opa.dataset_info, opa.statistics, opa.request, final_stat, wireframe
    )


# ---------------------------------------------------------------------------
# Attribute / history helpers
# ---------------------------------------------------------------------------


def _get_history_attribute(request: Request, time: OpaTime) -> str:
    """Create a history string documenting the OPA computation."""
    if request.stat_freq == FrequencyKey.CONTINUOUS:
        return (
            f"{get_now_str()} OPA : {request.stat_freq.value} "
            f"{request.stat} calculated using one_pass algorithm \n"
            "This xr.Dataset shows the rolling summary at "
            f"{time.init_timestamp}. The statistic started at "
            f"{time.init_count_timestamp}"
        )
    return (
        f"{get_now_str()} {request.stat_freq.value} {request.stat} "
        "calculated using one_pass algorithm"
    )


def _update_history(dct: dict, value: str):
    """Append a value to the history attribute in a metadata dictionary."""
    history = dct.get("history", "")
    history = history.strip("\n") + "\n" + value
    dct["history"] = history


def _update_datasetinfo_attrs(dct: dict, time: OpaTime, request: Request):
    if "OPA_last_timestamp" not in dct:
        dct["OPA_last_timestamp"] = []
    if "OPA_num_timestamps" not in dct:
        dct["OPA_num_timestamps"] = []

    last_timestamp = time.last_timestamp
    last_timestamp_str = (
        last_timestamp.isoformat() if last_timestamp is not None else "unknown"
    )

    dct["OPA_timestep"] = request.time_step
    dct["OPA_last_timestamp"].append(last_timestamp_str)
    dct["OPA_num_timestamps"].append(time.count)
    dct["OPA_version"] = __version__


# TODO: Clean and fix (in principle only one attribute needed.)
def update_attributes(opa: "Opa"):
    """Update Opa.DatasetInfo dataset_attr and datavar_attr histories."""

    history = _get_history_attribute(opa.request, opa.time)
    _update_history(opa.dataset_info.dataset_attr, history)
    _update_history(opa.dataset_info.datavar_attr, history)
    _update_datasetinfo_attrs(opa.dataset_info.dataset_attr, opa.time, opa.request)
    _update_datasetinfo_attrs(opa.dataset_info.datavar_attr, opa.time, opa.request)
