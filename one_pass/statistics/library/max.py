"""One-Pass max library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from logging import Logger
from typing import Optional, Tuple, TYPE_CHECKING

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.options import FrequencyKey
from one_pass.request import Request
from .base import BaseCumulative
from .min import MinMaxComputer

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


class MaxComputer(MinMaxComputer):
    """Computer for the maximum value statistic."""

    stat_key = "max"

    class Cumulative(BaseCumulative):
        """Cumulative state for the maximum statistic."""

        def __init__(self, shape: tuple) -> None:
            unit = "ns"
            self.max: np.ndarray = np.zeros(shape, dtype=np.float64)
            self.timings: np.ndarray = np.full(
                shape, np.datetime64("NaT", unit), dtype=f"datetime64[{unit}]"
            )

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "MaxComputer.Cumulative":
        return cls.Cumulative(shape)

    def _preprocess(
        self, data_source: xr.DataArray, weight: int
    ) -> Tuple[np.ndarray, np.ndarray]:
        """Extract chunk-level maxima and corresponding timestamps."""
        ax_num = data_source.get_axis_num("time")
        arr = data_source.values
        times = data_source.time.values

        max_index = np.argmax(arr, axis=ax_num)
        max_values = np.max(arr, axis=ax_num, keepdims=True)
        max_times = times[max_index][np.newaxis, ...]
        return max_values, max_times

    def _calculate(
        self,
        prev_max: np.ndarray,
        prev_timings: np.ndarray,
        preprocessed: Tuple[np.ndarray, np.ndarray],
        weight: int,
        count: int,
        count_continuous: int,
    ) -> Tuple[np.ndarray, np.ndarray]:
        """Merge chunk maxima with cumulative state."""
        data_source, data_source_time = preprocessed

        has_previous = (self.stat_freq != FrequencyKey.CONTINUOUS and count > 0) or (
            self.stat_freq == FrequencyKey.CONTINUOUS and count_continuous > 0
        )

        if has_previous:
            mask = data_source > prev_max
            values = np.where(mask, data_source, prev_max)
            times = np.where(mask, data_source_time, prev_timings)
        else:
            values = data_source
            times = data_source_time
        return values, times

    def update(
        self,
        cum: "MaxComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        preprocessed = self._preprocess(data_source, weight)
        cum.max, cum.timings = self._calculate(
            cum.max,
            cum.timings,
            preprocessed,
            weight,
            time.count,
            time.count_continuous,
        )

    def finalize(
        self,
        cum: "MaxComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.max

    @classmethod
    def from_request(cls, request: Request) -> MaxComputer:
        return cls(request.stat_freq)
