"""One-Pass mean diurnal cycle (MDC) library.

MDC (Mean Diurnal Cycle) computes the mean value for each intra-day time bin
(typically "hour of day") across the full aggregation period.

The number of bins is derived from ``request.time_step``:

- bins_per_day = (24 * 60) / time_step_minutes

So for hourly data (time_step=60) MDC yields 24 bins; for half-hourly (30) it
yields 48 bins, etc.
"""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from logging import Logger
from typing import Optional, TYPE_CHECKING

import numpy as np
import pandas as pd
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.options import StatKey
from one_pass.request import Request
from .base import BaseCumulative, StatComputer
from .utils import make_attr

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


def _bins_per_day(time_step_minutes: int) -> int:
    day_minutes = 24 * 60
    if day_minutes % time_step_minutes != 0:
        raise ValueError(
            "MDC requires request.time_step to divide 1440 minutes exactly. "
            f"Got time_step={time_step_minutes}."
        )
    return day_minutes // time_step_minutes


def _bin_index(timestamp: pd.Timestamp, time_step_minutes: int, n_bins: int) -> int:
    minutes_into_day = int(timestamp.hour) * 60 + int(timestamp.minute)
    idx = minutes_into_day // time_step_minutes
    # Guard against any weirdness (DST / sub-minute timestamps / rounding)
    if idx < 0:
        return 0
    if idx >= n_bins:
        return n_bins - 1
    return int(idx)


class MdcComputer(StatComputer):
    """Computer for mean diurnal cycle (MDC)."""

    stat_key = "mdc"

    class Cumulative(BaseCumulative):
        """Cumulative state for MDC.

        Stores:
        - mean: (1, n_bins, *spatial)
        - counts: (n_bins,) number of samples accumulated in each bin
        """

        def __init__(self, shape: tuple, n_bins: int) -> None:
            self.mdc: np.ndarray = np.zeros(
                (shape[0], n_bins, *shape[1:]), dtype=np.float64
            )
            self.counts: np.ndarray = np.zeros((n_bins,), dtype=np.int64)

    def __init__(self, time_step_minutes: int) -> None:
        self.time_step_minutes = int(time_step_minutes)
        self.n_bins = _bins_per_day(self.time_step_minutes)

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "MdcComputer.Cumulative":
        n_bins = _bins_per_day(int(request.time_step))
        return cls.Cumulative(shape, n_bins)

    def update(
        self,
        cum: "MdcComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        # Bin each timestep in the incoming chunk by "time-of-day bin"
        timestamps = [pd.to_datetime(t) for t in data_source.time.data]
        bin_ids = np.array(
            [_bin_index(ts, self.time_step_minutes, self.n_bins) for ts in timestamps],
            dtype=np.int64,
        )

        # For each bin present in the chunk, compute the chunk mean for that bin
        # and apply a weighted streaming mean update against the cumulative mean.
        for b in np.unique(bin_ids):
            idxs = np.where(bin_ids == b)[0]
            if idxs.size == 0:
                continue

            # Select those timesteps and average across time dimension.
            # Result keeps a leading time=1 dimension to match cumulative layout.
            sub = data_source.isel(time=idxs)
            chunk_mean = sub.mean(dim="time", dtype=np.float64, keepdims=True).data

            prev_mean = cum.mdc[:, b, ...]
            prev_count = int(cum.counts[b])
            weight = int(idxs.size)
            new_count = prev_count + weight

            cum.mdc[:, b, ...] = (
                prev_mean + weight * (chunk_mean - prev_mean) / new_count
            )
            cum.counts[b] = new_count

    def finalize(
        self,
        cum: "MdcComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.mdc

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: "MdcComputer.Cumulative",
    ) -> xr.DataArray:
        """Add diurnal-bin dimension to the wireframe."""
        wireframe = wireframe.expand_dims(dim={"diurnal": self.n_bins}, axis=1)
        diurnal_hours = np.arange(self.n_bins, dtype=np.float64) * (
            self.time_step_minutes / 60.0
        )
        new_coord_attrs = {"history": make_attr(StatKey.MDC.value)}
        wireframe = wireframe.assign_coords(
            diurnal=("diurnal", diurnal_hours, new_coord_attrs)
        )
        return wireframe

    @classmethod
    def from_request(cls, request: Request) -> "MdcComputer":
        return cls(time_step_minutes=int(request.time_step))
