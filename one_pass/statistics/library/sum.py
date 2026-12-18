"""One-Pass sum library."""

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


class SumComputer(StatComputer):
    """Computer for the sum statistic."""

    stat_key = "sum"

    class Cumulative(BaseCumulative):
        """Cumulative state for the sum statistic."""

        def __init__(self, shape: tuple) -> None:
            self.sum: np.ndarray = np.zeros(shape, dtype=np.float64)

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "SumComputer.Cumulative":
        return cls.Cumulative(shape)

    def _preprocess(self, data_source: xr.DataArray, weight: int) -> xr.DataArray:
        """Sum over the time axis when the chunk spans multiple timesteps."""
        if weight > 1:
            ax_num = data_source.get_axis_num("time")
            data_source = np.sum(data_source, axis=ax_num, keepdims=True)
        return data_source

    def _calculate(
        self,
        prev_sum: np.ndarray,
        data_source: xr.DataArray,
        weight: int,
    ) -> np.ndarray:
        """Accumulate chunk total into the running sum."""
        return prev_sum + data_source.data

    def update(
        self,
        cum: "SumComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        preprocessed = self._preprocess(data_source, weight)
        cum.sum = self._calculate(cum.sum, preprocessed, weight)

    def finalize(
        self,
        cum: "SumComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.sum

    @classmethod
    def from_request(cls, request: Request) -> SumComputer:
        return cls()
