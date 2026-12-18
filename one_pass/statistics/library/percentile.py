"""One-Pass percentile library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

import os
import pickle
from logging import Logger
from typing import Callable, List, Optional, Sequence, Tuple

from joblib import Parallel, delayed
import numpy as np
from numpy.typing import NDArray
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mp import MP_get_indices
from one_pass.mpi import MPI, MPI_COMM, MPI_LAUNCHED, MPI_RANK, MPI_get_indices
from one_pass.options import StatKey
from one_pass.request import Request
from .utils import get_memmap_path, make_attr
from .tdigest.update import TdigestComputer


def _worker_compute_percentiles_mmap(
    checkpoint_file: str,
    percentile_list: List[float],
    mmap_path: str,
    mmap_shape: Tuple[int, ...],
    start_index: int,
) -> None:
    """Worker function that computes percentiles and writes to a memory-mapped file.

    Runs in a separate process. Loads TDigests from the checkpoint file,
    computes percentiles, and writes results directly into the memory-mapped
    array at the correct column offset.

    Parameters
    ----------
    checkpoint_file : str
        Path to the worker's checkpoint file containing TDigests.
    percentile_list : list of float
        List of percentiles to compute.
    mmap_path : str
        File path of the memory-mapped array for percentiles.
    mmap_shape : tuple of int
        Shape of the full percentiles array ``(n_percentiles, size_data_source)``.
    start_index : int
        Column offset in the shared array where this worker's results begin.
    """
    percentiles = np.memmap(mmap_path, dtype=np.float64, mode="r+", shape=mmap_shape)

    with open(checkpoint_file, "rb") as f:
        local_tdigests = pickle.load(f)

    for j, tdigest in enumerate(local_tdigests):
        percentiles[:, start_index + j] = tdigest.quantile(percentile_list)

    percentiles.flush()


def _finalize_percentile_mp(
    checkpoint_file_fn: Callable[[int, int], str],
    percentile_list: list,
    n_percentiles: int,
    n_workers: int,
    size_data_source: int,
) -> NDArray:
    """Compute percentiles from worker checkpoint files in MP mode.

    Creates a memory-mapped array for percentiles, then spawns parallel
    workers that load their TDigests and write quantile results directly into
    the mapped file.

    Parameters
    ----------
    checkpoint_file_fn : callable
        ``(worker_id, n_workers) -> path`` factory for per-worker checkpoint files.
    percentile_list : list of float
        List of percentiles to compute.
    n_percentiles : int
        Number of percentiles.
    n_workers : int
        Number of parallel workers.
    size_data_source : int
        Total size of the data source (number of spatial grid points).

    Returns
    -------
    NDArray
        Percentiles array with shape ``(n_percentiles, size_data_source)``.
    """
    mmap_shape = (n_percentiles, size_data_source)
    mmap_path = get_memmap_path("percentiles")

    try:
        mmap_arr = np.memmap(mmap_path, dtype=np.float64, mode="w+", shape=mmap_shape)
    except PermissionError:
        # Fallback for environments where /dev/shm exists but isn't writable.
        mmap_path = Path(tempfile.gettempdir()) / mmap_path.name
        mmap_arr = np.memmap(mmap_path, dtype=np.float64, mode="w+", shape=mmap_shape)
    mmap_arr.flush()
    del mmap_arr

    try:
        worker_args = []
        for worker_id in range(n_workers):
            start_index, end_index = MP_get_indices(
                size_data_source, n_workers, worker_id
            )
            if end_index - start_index == 0:
                continue

            checkpoint_file = checkpoint_file_fn(worker_id, n_workers)
            if not os.path.exists(checkpoint_file):
                raise FileNotFoundError(
                    f"Missing worker file for worker {worker_id}. "
                    f"Expected at: {checkpoint_file}"
                )

            worker_args.append(
                (
                    checkpoint_file,
                    percentile_list,
                    str(mmap_path),
                    mmap_shape,
                    start_index,
                )
            )

        Parallel(n_jobs=n_workers)(
            delayed(_worker_compute_percentiles_mmap)(*args) for args in worker_args
        )

        percentiles = np.array(
            np.memmap(mmap_path, dtype=np.float64, mode="r", shape=mmap_shape)
        )
    finally:
        mmap_path.unlink(missing_ok=True)

    return percentiles


def finalize_percentile(
    tdigests: Optional[list],
    percentile_list: Sequence[float],
    size: int,
    shape: tuple,
    workers: int,
    checkpoint_file_fn: Callable[[int, int], str],
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> np.ndarray:
    """Convert TDigests into percentiles and reshape to the original spatial grid.

    In MP mode (``workers > 1``), loads TDigests from worker checkpoint files
    and computes percentiles in parallel via memory-mapped output arrays.

    Parameters
    ----------
    tdigests : list of TDigest or None
        Cumulative TDigest objects (used only in serial mode).
    percentile_list : sequence of float
        Percentiles to compute.
    size : int
        Total number of spatial grid points (``spacial_size``).
    shape : tuple
        Shape of the data source tail (used for final reshaping).
    workers : int
        Number of parallel workers (1 = serial mode).
    checkpoint_file_fn : callable
        ``(worker_id, n_workers) -> path`` factory for per-worker checkpoint files.

    Returns
    -------
    np.ndarray
        Shape ``(1, n_percentiles, *spatial_dims)``.
    """
    if percentile_list is None:
        raise ValueError("percentile_list must be set before finalization")
    if size is None:
        raise ValueError("Data source size must be set before finalization")
    if shape is None:
        raise ValueError("Data source shape must be set before finalization")

    n_percentiles = len(percentile_list)

    if workers > 1:
        percentiles = _finalize_percentile_mp(
            checkpoint_file_fn, list(percentile_list), n_percentiles, workers, size
        )
    else:
        if tdigests is None:
            raise RuntimeError(
                "tdigests is None. This should have been populated during initialization."
            )
        size_digests = len(tdigests)
        percentiles = np.empty((n_percentiles, size_digests))
        for j, tdigest in enumerate(tdigests):
            percentiles[:, j] = tdigest.quantile(percentile_list)

    final_size = [n_percentiles, *shape[1:]]

    # Scatter values back into the full spatial grid if a mask is present
    if mask is not None:
        total_spatial = int(np.prod(shape[1:]))
        full_percentiles = np.full((n_percentiles, total_spatial), np.nan)
        full_percentiles[:, np.asarray(mask).ravel()] = percentiles
        percentiles = full_percentiles.reshape(final_size)
    else:
        percentiles = np.reshape(percentiles, final_size)

    # Add axis for time
    return np.expand_dims(percentiles, axis=0)


# pylint: disable=R0914
def finalize_percentile_mpi(
    tdigests: list,
    percentile_list: Sequence[float],
    size: int,
    shape: tuple,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> Optional[np.ndarray]:
    """MPI version of finalize_percentile.

    Distributes TDigest processing across MPI ranks and gathers results on
    rank 0.

    Parameters
    ----------
    tdigests : list of TDigest
        Cumulative TDigest objects (each rank processes its local slice).
    percentile_list : sequence of float
        Percentiles to compute.
    size : int
        Total number of spatial grid points.
    shape : tuple
        Shape of the data source tail.

    Returns
    -------
    np.ndarray or None
        On rank 0: shape ``(1, n_percentiles, *spatial_dims)``.
        On non-root ranks: ``None``.
    """

    if percentile_list is None:
        raise ValueError("percentile_list must be set before MPI finalization")
    if size is None or shape is None:
        raise ValueError(
            "Data source size and shape must be set before MPI finalization"
        )

    start_index, end_index = MPI_get_indices(size)
    n_percentiles = len(percentile_list)

    if start_index is None or end_index is None:
        local_width = 0
        local_percentiles = np.empty((n_percentiles, 0))
    else:
        local_width = end_index - start_index
        local_tdigests = tdigests[start_index:end_index]
        local_percentiles = np.empty((n_percentiles, local_width))
        for j, tdigest in enumerate(local_tdigests):
            if tdigest is None:
                raise RuntimeError(
                    f"TDigest at index {start_index + j} is None - initialization failed"
                )
            local_percentiles[:, j] = tdigest.quantile(percentile_list)

    local_widths = MPI_COMM.allgather(local_width)

    if MPI_RANK == 0:
        # Gather buffer matches actual data size (may be smaller than full grid when masked)
        global_percentiles = np.empty((n_percentiles, size_data_source))

        # Calculate number of elements each rank will send
        recvcounts = [n_percentiles * w for w in local_widths]
        displs = np.insert(np.cumsum(recvcounts[:-1]), 0, 0)
    else:
        global_percentiles = None
        recvcounts = None
        displs = None

    MPI_COMM.Gatherv(
        sendbuf=local_percentiles.ravel(),
        recvbuf=(
            global_percentiles.ravel() if MPI_RANK == 0 else None,
            recvcounts,
            displs,
            MPI.DOUBLE,
        ),
        root=0,
    )

    if MPI_RANK == 0:
        # The MPI Gatherv operation reconstructs data in rank order
        # Since MPI_get_indices distributes work sequentially across the flattened spatial grid,
        # the gathered data is already in the correct spatial order

        final_size = [n_percentiles, *shape[1:]]

        # Scatter values back into the full spatial grid if a mask is present
        if mask is not None:
            total_spatial = int(np.prod(shape[1:]))
            full_percentiles = np.full((n_percentiles, total_spatial), np.nan)
            full_percentiles[:, np.asarray(mask).ravel()] = global_percentiles
            percentiles = full_percentiles.reshape(final_size)
        else:
            percentiles = np.reshape(global_percentiles, final_size)

        # Add time dimension
        return np.expand_dims(percentiles, axis=0)

    return None


class PercentileComputer(TdigestComputer):
    """Computer for the percentile statistic."""

    stat_key = "percentile"

    def __init__(self, percentile_list: List[float], **kwargs) -> None:
        super().__init__(**kwargs)
        self.percentile_list = percentile_list

    def finalize(
        self,
        cum: "TdigestComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[np.ndarray]:
        if MPI_LAUNCHED:
            logger.debug("Finalize function: finalize_percentile_mpi")
            return finalize_percentile_mpi(
                cum.tdigest,
                self.percentile_list,
                data_set_info.spacial_size,
                data_set_info.spacial_shape,
                data_set_info.mask,
            )
        logger.debug("Finalize function: finalize_percentile")
        return finalize_percentile(
            cum.tdigest,
            self.percentile_list,
            data_set_info.spacial_size,
            data_set_info.spacial_shape,
            workers,
            self.checkpoint_file_for_worker,
            data_set_info.mask,
        )

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: "TdigestComputer.Cumulative",
    ) -> xr.DataArray:
        """Add percentile dimension to the wireframe."""

        wireframe = wireframe.expand_dims(
            dim={StatKey.PERCENTILE: np.size(self.percentile_list)}, axis=1
        )
        new_coord_attrs = {"history": make_attr(StatKey.PERCENTILE.value)}
        wireframe = wireframe.assign_coords(
            percentile=(
                "percentile",
                np.array(self.percentile_list),
                new_coord_attrs,
            )
        )
        return wireframe

    @classmethod
    def from_request(cls, request: Request) -> PercentileComputer:
        return cls(
            percentile_list=request.percentile_list,
            compression=request.compression,
            checkpoint_filepath=request.checkpoint_filepath,
            checkpoint_file_for_worker=request.checkpoint_file_for_worker,
            variable=request.variable,
            stat_value=str(request.stat),
        )
