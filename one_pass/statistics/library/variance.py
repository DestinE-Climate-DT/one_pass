"""One-Pass variance library."""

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
from .mean import two_pass_mean

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


def two_pass_var(data_source: xr.DataArray) -> np.ndarray:
    """Compute sample variance using NumPy's two-pass algorithm.

    Uses NumPy's var function with ddof=1 (sample variance) to compute
    variance over the time dimension for data chunks with multiple time steps.

    Parameters
    ----------
    data_source : xr.DataArray
        Input data chunk with time dimension greater than 1.

    Returns
    -------
    np.ndarray
        Sample variance values over the time dimension with shape (1, ...).
    """
    ax_num = data_source.get_axis_num("time")
    return np.var(data_source, axis=ax_num, dtype=np.float64, keepdims=True, ddof=1)


class VarBaseComputer(StatComputer):
    """Shared update logic for VAR and STD.

    Both statistics track the same M2 accumulator and mean; they differ only
    in how :meth:`finalize` converts the cumulative state to an output array.
    """

    class Cumulative(BaseCumulative):
        """Cumulative state for variance/std statistics."""

        def __init__(self, shape: tuple) -> None:
            self.var: np.ndarray = np.zeros(shape, dtype=np.float64)
            self.mean: np.ndarray = np.zeros(shape, dtype=np.float64)

    def __init__(self, stat_freq: FrequencyKey) -> None:
        self.stat_freq = stat_freq

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "VarBaseComputer.Cumulative":
        return cls.Cumulative(shape)

    def _remultiply_variance(
        self,
        prev_var: np.ndarray,
        count: int,
        count_continuous: int,
    ) -> np.ndarray:
        """Restore variance to M2 form for continuous statistics.

        For continuous statistics, variance is divided by (n-1) at output
        time.  Before continuing computation with new data this method
        restores the value to its M2 (sum of squared deviations) form.
        """
        if (
            self.stat_freq == FrequencyKey.CONTINUOUS
            and count_continuous > 0
            and count == 0
        ):
            return prev_var * (count_continuous - 1)
        return prev_var

    def _calculate(
        self,
        prev_mean: np.ndarray,
        prev_var: np.ndarray,
        data_source: xr.DataArray,
        weight: int,
        count: int,
        count_continuous: int,
    ) -> Tuple[np.ndarray, np.ndarray]:
        """Main variance calculation logic.

        Returns
        -------
        tuple[np.ndarray, np.ndarray]
            ``(new_m2_or_var, new_mean)`` — for ``weight > 1`` the mean is
            unchanged (``prev_mean`` is returned as-is).
        """
        old_mean = prev_mean.copy()

        if weight == 1:
            new_count = count + weight
            new_mean = prev_mean + weight * (data_source.data - prev_mean) / new_count
            new_m2 = prev_var + weight * (
                (data_source.data - old_mean) * (data_source.data - old_mean)
            )
            return new_m2, new_mean

        temp_mean = two_pass_mean(data_source)
        temp_var = two_pass_var(data_source) * (weight - 1)

        if self.stat_freq != FrequencyKey.CONTINUOUS:
            new_m2 = (
                prev_var
                + temp_var.data
                + np.square(old_mean - temp_mean.data)
                * ((count * weight) / (count + weight))
            )
        else:
            new_m2 = (
                prev_var
                + temp_var.data
                + np.square(old_mean - temp_mean.data)
                * ((count_continuous * weight) / (count_continuous + weight))
            )
        return new_m2, old_mean

    def _postprocess(
        self,
        m2: np.ndarray,
        count: int,
        weight: int,
        count_continuous: int,
        n_data: int,
    ) -> np.ndarray:
        """Convert M2 to variance at the final step; otherwise return M2 unchanged."""
        count_current = count + weight
        is_continuous = self.stat_freq == FrequencyKey.CONTINUOUS
        count_total = (count_continuous + weight) if is_continuous else count_current
        if count_current == n_data:
            return m2 / (count_total - 1)
        return m2

    def update(
        self,
        cum: "VarBaseComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        corrected_var = self._remultiply_variance(
            cum.var, time.count, time.count_continuous
        )
        new_m2, new_mean = self._calculate(
            cum.mean,
            corrected_var,
            data_source,
            weight,
            time.count,
            time.count_continuous,
        )
        cum.var = self._postprocess(
            new_m2, time.count, weight, time.count_continuous, time.n_data
        )
        if weight == 1:
            cum.mean = new_mean

    @classmethod
    @abstractmethod
    def from_request(cls, request: Request) -> VarBaseComputer: ...


class VarComputer(VarBaseComputer):
    """Computer for the variance statistic."""

    stat_key = "var"

    def finalize(
        self,
        cum: "VarBaseComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.var

    @classmethod
    def from_request(cls, request: Request) -> VarComputer:
        return cls(request.stat_freq)
