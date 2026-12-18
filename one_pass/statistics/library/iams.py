"""One-Pass IAMS library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from logging import Logger
from typing import Optional, TYPE_CHECKING

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.request import Request
from one_pass.statistics.iams import Iams
from .base import BaseCumulative, StatComputer
from .utils import make_attr

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


def _compute_window_sum(iams: Iams, start: int, length: int) -> np.ndarray:
    """Compute sum over a rolling window in circular buffer with wrap-around support.

    Parameters
    ----------
    iams : Iams
        IAMS state object containing the circular buffer.
    start : int
        Starting index in the buffer.
    length : int
        Window length (number of elements to sum).

    Returns
    -------
    np.ndarray
        Sum of values in the window with shape (1, ...).
    """
    buffer = iams.buffer
    full_length = buffer.shape[0]

    if start + length <= full_length:
        return buffer[start : start + length, :].sum(axis=0, keepdims=True)

    part1 = buffer[start:, :].sum(axis=0, keepdims=True)
    part2 = buffer[: length - (full_length - start), :].sum(axis=0, keepdims=True)
    return part1 + part2


def _update_windows(iams: Iams, global_count: int) -> None:
    """Update IAMS maxima for all duration windows after adding new data.

    Parameters
    ----------
    iams : Iams
        IAMS state object to update.
    global_count : int
        Current global count (unused but part of interface).
    """
    full_length = iams.buffer.shape[0]
    pos = global_count % full_length

    for idx, n_data in enumerate(iams.n_data_durations):
        if global_count + 1 < n_data:
            continue
        start = (pos - n_data + 1) % full_length
        window_sum = _compute_window_sum(iams, start, n_data)
        iams.cumulative[idx, :] = np.maximum(iams.cumulative[idx, :], window_sum)


def calculate_iams(
    iams: Iams,
    data_chunk: np.ndarray,
    weight: int,
    count: int,
) -> np.ndarray:
    """Merge new data with rolling IAMS state.

    Updates the circular buffer and performs one-pass window sums to update
    the cumulative maxima.

    Parameters
    ----------
    iams : Iams
        IAMS state object (modified in place).
    data_chunk : np.ndarray
        Raw data values to incorporate.
    weight : int
        Number of time steps in the chunk.
    count : int
        Current count of time steps before this update.

    Returns
    -------
    np.ndarray
        Updated cumulative maxima for all durations.
    """
    full_length = iams.n_data_durations[-1]
    position = count % full_length

    for step in range(weight):
        iams.buffer[position : position + 1, :] = data_chunk[step : step + 1, :, :]
        _update_windows(iams, count)
        count += 1
        position = count % full_length

    return iams.cumulative


class IamsComputer(StatComputer):
    """Computer for the Incremental Annual Maximum Statistic."""

    stat_key = "iams"

    class Cumulative(BaseCumulative):
        """Cumulative state for the IAMS statistic."""

        def __init__(self, shape: tuple, time_step: float) -> None:
            self.iams: Iams = Iams(time_step, shape)

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "IamsComputer.Cumulative":
        return cls.Cumulative(shape, request.time_step)

    def update(
        self,
        cum: "IamsComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        calculate_iams(cum.iams, data_source.values, weight, time.count)

    def finalize(
        self,
        cum: "IamsComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        logger.debug("Finalize function: finalize_iams")
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return np.expand_dims(cum.iams.cumulative, axis=0)

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: "IamsComputer.Cumulative",
    ) -> xr.DataArray:
        """Add duration dimension to the wireframe."""
        durations = cum.iams.durations
        wireframe = wireframe.expand_dims(dim={"durations": np.size(durations)}, axis=1)
        new_coord_attrs = {"history": make_attr("duration")}
        wireframe = wireframe.assign_coords(
            durations=("durations", np.array(durations), new_coord_attrs)
        )
        return wireframe

    @classmethod
    def from_request(cls, request: Request) -> IamsComputer:
        return cls()


def update_iams(opa: "Opa", data_source: xr.DataArray, weight: int) -> np.ndarray:
    """Module-level update helper expected by `statistics.library` exports."""
    iams = opa.statistics.cumulative["iams"]
    return calculate_iams(iams, data_source.values, weight, opa.time.count)


def finalize_iams(opa: "Opa") -> np.ndarray:
    """Module-level finalize helper expected by `statistics.library` exports."""
    iams = opa.statistics.cumulative["iams"]
    return np.expand_dims(iams.cumulative, axis=0)
