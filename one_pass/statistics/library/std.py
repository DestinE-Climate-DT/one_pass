"""One-Pass std library."""

# pylint: disable=W0613

from __future__ import annotations

from logging import Logger
from typing import Optional

import numpy as np

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.request import Request
from .variance import VarBaseComputer

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917


class StdComputer(VarBaseComputer):
    """Computer for the standard deviation statistic.

    Shares the same M2 update logic as :class:`VarComputer`; the only
    difference is that ``finalize`` takes the square root of the variance.
    """

    stat_key = "std"

    def finalize(
        self,
        cum: "VarBaseComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        logger.debug("Finalize function: finalize_std")
        if MPI_LAUNCHED and MPI_RANK != 0:
            return None
        return np.sqrt(cum.var)

    @classmethod
    def from_request(cls, request: Request) -> StdComputer:
        return cls(request.stat_freq)
