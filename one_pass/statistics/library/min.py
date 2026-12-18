"""One-Pass min library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from abc import abstractmethod
from logging import Logger
from typing import Optional, Tuple, TYPE_CHECKING

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.options import FrequencyKey
from one_pass.request import Request
from .base import BaseCumulative, StatComputer

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


class MinMaxComputer(StatComputer):
    """Shared constructor for MIN and MAX computers."""

    def __init__(self, stat_freq: FrequencyKey) -> None:
        self.stat_freq = stat_freq

    @classmethod
    @abstractmethod
    def from_request(cls, request: Request) -> MinMaxComputer: ...


class MinComputer(MinMaxComputer):
    """Computer for the minimum value statistic."""

    stat_key = "min"

    class Cumulative(BaseCumulative):
        """Cumulative state for the minimum statistic."""

        def __init__(self, shape: tuple) -> None:
            unit = "ns"
            self.min: np.ndarray = np.zeros(shape, dtype=np.float64)
            self.timings: np.ndarray = np.full(
                shape, np.datetime64("NaT", unit), dtype=f"datetime64[{unit}]"
            )

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "MinComputer.Cumulative":
        return cls.Cumulative(shape)

    def _preprocess(
        self, data_source: xr.DataArray, weight: int
    ) -> Tuple[np.ndarray, np.ndarray]:
        """Extract chunk-level minima and corresponding timestamps."""
        ax_num = data_source.get_axis_num("time")
        arr = data_source.values
        times = data_source.time.values

        min_index = np.argmin(arr, axis=ax_num)
        min_values = np.min(arr, axis=ax_num, keepdims=True)
        min_times = times[min_index][np.newaxis, ...]
        return min_values, min_times

    def _calculate(
        self,
        prev_min: np.ndarray,
        prev_timings: np.ndarray,
        preprocessed: Tuple[np.ndarray, np.ndarray],
        weight: int,
        count: int,
        count_continuous: int,
    ) -> Tuple[np.ndarray, np.ndarray]:
        """Merge chunk minima with cumulative state."""
        data_source, data_source_time = preprocessed

        has_previous = (self.stat_freq != FrequencyKey.CONTINUOUS and count > 0) or (
            self.stat_freq == FrequencyKey.CONTINUOUS and count_continuous > 0
        )

        if has_previous:
            mask = data_source < prev_min
            values = np.where(mask, data_source, prev_min)
            times = np.where(mask, data_source_time, prev_timings)
        else:
            values = data_source
            times = data_source_time
        return values, times

    def update(
        self,
        cum: "MinComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        preprocessed = self._preprocess(data_source, weight)
        cum.min, cum.timings = self._calculate(
            cum.min,
            cum.timings,
            preprocessed,
            weight,
            time.count,
            time.count_continuous,
        )

    def finalize(
        self,
        cum: "MinComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.min

    @classmethod
    def from_request(cls, request: Request) -> MinComputer:
        return cls(request.stat_freq)
