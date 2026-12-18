"""One-Pass threshold library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from logging import Logger
from typing import List, Optional, TYPE_CHECKING

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.options import StatKey
from one_pass.request import Request
from .base import BaseCumulative, StatComputer
from .utils import make_attr

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


class ThreshExceedComputer(StatComputer):
    """Computer for the threshold exceedance statistic."""

    stat_key = "thresh_exceed"

    class Cumulative(BaseCumulative):
        """Cumulative state for the threshold exceedance statistic."""

        def __init__(self, shape: tuple, thresh_exceed: List[float]) -> None:
            self.thresh_exceed: np.ndarray = np.zeros(
                (shape[0], len(thresh_exceed), *shape[1:]), dtype=np.float64
            )

    def __init__(self, thresh_exceed: List[float]) -> None:
        self.thresh_exceed = thresh_exceed

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "ThreshExceedComputer.Cumulative":
        return cls.Cumulative(shape, request.thresh_exceed)

    def _preprocess(
        self,
        data_source: xr.DataArray,
        weight: int,
    ) -> xr.DataArray:
        """Convert raw data chunk to per-threshold exceedance counts.

        Returns an array of shape (1, num_thresholds, lat, lon) counting
        how many times each threshold was exceeded within the chunk.
        """
        thresholds = np.array(self.thresh_exceed)
        num_thresholds = thresholds.size

        data_exp = data_source.expand_dims({"threshold": num_thresholds}, axis=1)
        data_exp = data_exp.assign_coords({"threshold": thresholds})

        exceedances = data_exp > thresholds[:, np.newaxis, np.newaxis]

        if weight > 1:
            exceedances = exceedances.sum(dim="time", keepdims=True)
        else:
            exceedances = exceedances.astype(int).sum(dim="time", keepdims=True)
        return exceedances

    def _calculate(
        self,
        prev_counts: np.ndarray,
        data_source: xr.DataArray,
        weight: int,
    ) -> np.ndarray:
        """Accumulate exceedance counts."""
        return prev_counts + data_source

    def update(
        self,
        cum: "ThreshExceedComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> None:
        weight = data_source.time.size
        preprocessed = self._preprocess(data_source, weight)
        cum.thresh_exceed = self._calculate(cum.thresh_exceed, preprocessed, weight)

    def finalize(
        self,
        cum: "ThreshExceedComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return cum.thresh_exceed

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: "ThreshExceedComputer.Cumulative",
    ) -> xr.DataArray:
        """Add threshold dimension to the wireframe."""
        wireframe = wireframe.expand_dims(
            dim={"thresholds": len(self.thresh_exceed)}, axis=1
        )
        new_coord_attrs = {"history": make_attr(StatKey.THRESH_EXCEED.value)}
        wireframe = wireframe.assign_coords(
            thresholds=("thresholds", self.thresh_exceed, new_coord_attrs)
        )
        return wireframe

    @classmethod
    def from_request(cls, request: Request) -> ThreshExceedComputer:
        return cls(request.thresh_exceed)
