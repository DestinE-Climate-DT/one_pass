"""One-Pass mean library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from logging import Logger
from typing import Optional, TYPE_CHECKING

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.request import Request
from .base import BaseCumulative, StatComputer

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


def two_pass_mean(data_source: xr.DataArray) -> np.ndarray:
    """Compute mean using NumPy's two-pass algorithm.

    Uses NumPy's mean function to compute the mean over the time dimension
    for data chunks with multiple time steps.

    Parameters
    ----------
    data_source : xr.DataArray
        Input data chunk with time dimension greater than 1.

    Returns
    -------
    np.ndarray
        Mean values over the time dimension with shape (1, ...).
    """
    ax_num = data_source.get_axis_num("time")
    return np.mean(data_source, axis=ax_num, dtype=np.float64, keepdims=True)


class MeanComputer(StatComputer):
    """Computer for the arithmetic mean statistic."""

    stat_key = "mean"

    class Cumulative(BaseCumulative):
        """Cumulative state for the mean statistic."""

        def __init__(self, shape: tuple) -> None:
            self.mean: np.ndarray = np.zeros(shape, dtype=np.float64)

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "MeanComputer.Cumulative":
        return cls.Cumulative(shape)

    def _preprocess(self, data_source: xr.DataArray, weight: int) -> xr.DataArray:
        """Reduce multi-timestep chunks to a single value via two-pass mean."""
        if weight > 1:
            data_source = two_pass_mean(data_source)
        return data_source

    def _calculate(
        self,
        prev_mean: np.ndarray,
        data_source: xr.DataArray,
        weight: int,
        count: int,
    ) -> np.ndarray:
        """Apply one-pass mean update formula.

        Implements the online/streaming mean update algorithm:
        new_mean = old_mean + weight * (new_value - old_mean) / new_count
        """
        new_count = count + weight
        return prev_mean + weight * (data_source.data - prev_mean) / new_count

    def update(
        self,
        cum: "MeanComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        preprocessed = self._preprocess(data_source, weight)
        cum.mean = self._calculate(cum.mean, preprocessed, weight, time.count)

    def finalize(
        self,
        cum: "MeanComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.mean

    @classmethod
    def from_request(cls, request: Request) -> MeanComputer:
        return cls()
