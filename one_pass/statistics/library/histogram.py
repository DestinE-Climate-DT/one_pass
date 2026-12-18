"""One-Pass histogram library."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

import os
import logging
import pickle
from logging import Logger
from typing import Callable, Optional, Tuple

from joblib import Parallel, delayed
import numpy as np
from numpy.typing import NDArray
from tqdm import tqdm
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI, MPI_COMM, MPI_LAUNCHED, MPI_RANK, MPI_get_indices
from one_pass.request import Request
from .utils import get_memmap_path
from .tdigest.update import TdigestComputer


def _worker_compute_histograms_mmap(
    checkpoint_file: str,
    bins: int,
    hist_range: tuple,
    counts_path: str,
    edges_path: str,
    counts_shape: Tuple[int, ...],
    edges_shape: Tuple[int, ...],
    start_index: int,
) -> None:
    """Worker function that computes histograms and writes to memory-mapped files."""
    hist_counts = np.memmap(counts_path, dtype=np.int32, mode="r+", shape=counts_shape)
    hist_edges = np.memmap(edges_path, dtype=np.float64, mode="r+", shape=edges_shape)

    with open(checkpoint_file, "rb") as f:
        local_tdigests = pickle.load(f)

    for j, tdigest in enumerate(local_tdigests):
        histogram, bin_edges = tdigest.histogram(bins=bins, range=hist_range)
        hist_counts[:, start_index + j] = histogram
        hist_edges[:, start_index + j] = bin_edges

    hist_counts.flush()
    hist_edges.flush()


def _finalize_histogram_mp(
    checkpoint_file_fn: Callable[[int, int], str],
    bins: int,
    hist_range: Optional[tuple],
    n_workers: int,
    size_data_source: int,
) -> Tuple[NDArray, NDArray]:
    """Compute histograms from worker checkpoint files in MP mode.

    Parameters
    ----------
    checkpoint_file_fn : callable
        ``(worker_id, n_workers) -> path`` factory for per-worker checkpoint files.
    bins : int
        Number of bins for histogram.
    hist_range : tuple or None
        Range for histogram bins.
    n_workers : int
        Number of parallel workers.
    size_data_source : int
        Total size of the data source.

    Returns
    -------
    tuple of (NDArray, NDArray)
        ``(hist_counts, hist_edges)`` with shapes ``(bins, size_data_source)``
        and ``(bins + 1, size_data_source)`` respectively.
    """
    from one_pass.mp import MP_get_indices as _mp_get_indices

    counts_shape = (bins, size_data_source)
    edges_shape = (bins + 1, size_data_source)

    counts_path = get_memmap_path("hist_counts")
    edges_path = get_memmap_path("hist_edges")

    try:
        mmap_counts = np.memmap(
            counts_path, dtype=np.int32, mode="w+", shape=counts_shape
        )
        mmap_edges = np.memmap(
            edges_path, dtype=np.float64, mode="w+", shape=edges_shape
        )
    except PermissionError:
        # Fallback for environments where /dev/shm exists but isn't writable.
        counts_path = Path(tempfile.gettempdir()) / counts_path.name
        edges_path = Path(tempfile.gettempdir()) / edges_path.name
        mmap_counts = np.memmap(
            counts_path, dtype=np.int32, mode="w+", shape=counts_shape
        )
        mmap_edges = np.memmap(
            edges_path, dtype=np.float64, mode="w+", shape=edges_shape
        )
    mmap_counts.flush()
    mmap_edges.flush()
    del mmap_counts, mmap_edges

    try:
        worker_args = []
        for worker_id in range(n_workers):
            start_index, end_index = _mp_get_indices(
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
                    bins,
                    hist_range,
                    str(counts_path),
                    str(edges_path),
                    counts_shape,
                    edges_shape,
                    start_index,
                )
            )

        Parallel(n_jobs=n_workers)(
            delayed(_worker_compute_histograms_mmap)(*args) for args in worker_args
        )

        hist_counts = np.array(
            np.memmap(counts_path, dtype=np.int32, mode="r", shape=counts_shape)
        )
        hist_edges = np.array(
            np.memmap(edges_path, dtype=np.float64, mode="r", shape=edges_shape)
        )
    finally:
        counts_path.unlink(missing_ok=True)
        edges_path.unlink(missing_ok=True)

    return hist_counts, hist_edges


def finalize_histogram(
    tdigests: Optional[list],
    bins: int,
    hist_range: Optional[tuple],
    size: int,
    shape: tuple,
    workers: int,
    checkpoint_file_fn: Callable[[int, int], str],
    logger: logging.Logger,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> Tuple[np.ndarray, np.ndarray]:
    """Convert TDigests into histograms and reshape to the original spatial grid.

    In MP mode (``workers > 1``), loads TDigests from worker checkpoint files
    and computes histograms in parallel via memory-mapped output arrays.

    Parameters
    ----------
    tdigests : list of TDigest or None
        Cumulative TDigest objects (used only in serial mode).
    bins : int
        Number of histogram bins (or array of bin edges).
    hist_range : tuple or None
        ``(min, max)`` range for histogram.
    size : int
        Total number of spatial grid points.
    shape : tuple
        Shape of the data source tail.
    workers : int
        Number of parallel workers (1 = serial mode).
    checkpoint_file_fn : callable
        ``(worker_id, n_workers) -> path`` factory for per-worker checkpoint files.
    logger : Logger
        Logger for debug output.

    Returns
    -------
    tuple of (np.ndarray, np.ndarray)
        ``(hist_counts, hist_edges)`` each with shape ``(1, bins[+1], *spatial_dims)``.
    """
    assert size is not None
    assert shape is not None

    if workers > 1:
        hist_counts, hist_edges = _finalize_histogram_mp(
            checkpoint_file_fn, bins, hist_range, workers, size
        )
    else:
        if tdigests is None:
            raise RuntimeError(
                "tdigests is None. This should have been populated during initialization."
            )
        size_digests = len(tdigests)
        hist_counts = np.empty((bins, size_digests), dtype=np.int32)
        hist_edges = np.empty((bins + 1, size_digests), dtype=np.float64)
        with_pbar = logger.isEnabledFor(logging.DEBUG)
        for j, tdigest in tqdm(
            enumerate(tdigests),
            desc="Extracting histogram from digests",
            disable=not with_pbar,
        ):
            histogram, bin_edges = tdigest.histogram(bins=bins, range=hist_range)
            hist_counts[:, j] = histogram
            hist_edges[:, j] = bin_edges

    # Scatter values back into the full spatial grid if a mask is present
    final_size_counts = [bins, *shape[1:]]
    final_size_edges = [bins + 1, *shape[1:]]

    if mask is not None:
        total_spatial = int(np.prod(shape[1:]))
        flat_mask = np.asarray(mask).ravel().astype(bool)

        full_counts = np.zeros((bins, total_spatial), dtype=hist_counts.dtype)
        full_counts[:, flat_mask] = hist_counts
        hist_counts = full_counts.reshape(final_size_counts)

        full_edges = np.full((bins + 1, total_spatial), np.nan)
        full_edges[:, flat_mask] = hist_edges
        hist_edges = full_edges.reshape(final_size_edges)
    else:
        hist_counts = np.reshape(hist_counts, final_size_counts)
        hist_edges = np.reshape(hist_edges, final_size_edges)

    # Add axis for time
    hist_counts = np.expand_dims(hist_counts, axis=0)
    hist_edges = np.expand_dims(hist_edges, axis=0)
    return hist_counts, hist_edges


def finalize_histogram_mpi(
    tdigests: list,
    bins: int,
    hist_range: Optional[tuple],
    size: int,
    shape: tuple,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> Optional[Tuple[np.ndarray, np.ndarray]]:
    """MPI version of finalize_histogram.

    Distributes TDigest processing across MPI ranks and gathers results on
    rank 0.

    Parameters
    ----------
    tdigests : list of TDigest
        Cumulative TDigest objects (each rank processes its local slice).
    bins : int
        Number of histogram bins.
    hist_range : tuple or None
        Range for histogram.
    size : int
        Total number of spatial grid points.
    shape : tuple
        Shape of the data source tail.

    Returns
    -------
    tuple of (np.ndarray, np.ndarray) or None
        On rank 0: ``(hist_counts, hist_edges)`` each with shape
        ``(1, bins[+1], *spatial_dims)``.
        On non-root ranks: ``None``.
    """
    if size is None or shape is None:
        raise ValueError(
            "Data source size and shape must be set before MPI finalization"
        )

    if bins is None:
        bins = 10

    start_index, end_index = MPI_get_indices(size)

    if start_index is None or end_index is None:
        local_width = 0
        hist_counts = np.empty((bins, 0), dtype=np.int32)
        hist_edges = np.empty((bins + 1, 0), dtype=np.float64)
    else:
        local_width = end_index - start_index
        hist_counts = np.empty((bins, local_width), dtype=np.int32)
        hist_edges = np.empty((bins + 1, local_width), dtype=np.float64)

        local_tdigests = tdigests[start_index:end_index]
        for j, tdigest in enumerate(local_tdigests):
            if tdigest is None:
                raise RuntimeError(
                    f"TDigest at index {start_index + j} is None - initialization failed"
                )
            histogram, bin_edges = tdigest.histogram(bins=bins, range=hist_range)
            hist_counts[:, j] = histogram
            hist_edges[:, j] = bin_edges

    local_widths = MPI_COMM.allgather(local_width)
    start_end = (start_index or 0, end_index or 0)
    all_start_end = MPI_COMM.allgather(start_end)

    if MPI_RANK == 0:
        # Gather buffers match actual data size (may be smaller than full grid when masked)
        global_hist_counts = np.empty(bins * size, dtype=np.int32)
        global_hist_edges = np.empty((bins + 1) * size, dtype=np.float64)

        recvcounts_hist = [bins * w for w in local_widths]
        recvcounts_edges = [(bins + 1) * w for w in local_widths]
        displs_hist = np.insert(np.cumsum(recvcounts_hist[:-1]), 0, 0)
        displs_edges = np.insert(np.cumsum(recvcounts_edges[:-1]), 0, 0)
    else:
        global_hist_counts = None
        global_hist_edges = None
        recvcounts_hist = None
        recvcounts_edges = None
        displs_hist = None
        displs_edges = None

    mpi_dtype_counts = MPI.INT32_T
    mpi_dtype_edges = MPI.DOUBLE

    MPI_COMM.Gatherv(
        sendbuf=hist_counts.ravel(),
        recvbuf=(
            global_hist_counts if MPI_RANK == 0 else None,
            recvcounts_hist,
            displs_hist,
            mpi_dtype_counts,
        ),
        root=0,
    )

    MPI_COMM.Gatherv(
        sendbuf=hist_edges.ravel(),
        recvbuf=(
            global_hist_edges if MPI_RANK == 0 else None,
            recvcounts_edges,
            displs_edges,
            mpi_dtype_edges,
        ),
        root=0,
    )

    if MPI_RANK == 0:
        flat_counts = np.empty((bins, size), dtype=np.int32)
        flat_edges = np.empty((bins + 1, size), dtype=np.float64)

        offset_counts = 0
        offset_edges = 0
        for (start, end), w in zip(all_start_end, local_widths):
            if w == 0:
                continue
            flat_counts[:, start:end] = global_hist_counts[
                offset_counts : offset_counts + bins * w
            ].reshape(bins, w)
            flat_edges[:, start:end] = global_hist_edges[
                offset_edges : offset_edges + (bins + 1) * w
            ].reshape(bins + 1, w)
            offset_counts += bins * w
            offset_edges += (bins + 1) * w

        final_shape_counts = [bins, *shape[1:]]
        final_shape_edges = [bins + 1, *shape[1:]]

        # Scatter values back into the full spatial grid if a mask is present
        if mask is not None:
            total_spatial = int(np.prod(shape[1:]))
            flat_mask = np.asarray(mask).ravel().astype(bool)

            full_counts = np.zeros((bins, total_spatial), dtype=np.int32)
            full_counts[:, flat_mask] = flat_counts
            hist_counts = full_counts.reshape(final_shape_counts)

            full_edges = np.full((bins + 1, total_spatial), np.nan)
            full_edges[:, flat_mask] = flat_edges
            hist_edges = full_edges.reshape(final_shape_edges)
        else:
            assert flat_counts.size == np.prod(final_shape_counts)
            assert flat_edges.size == np.prod(final_shape_edges)
            hist_counts = flat_counts.reshape(final_shape_counts)
            hist_edges = flat_edges.reshape(final_shape_edges)

    return None


class HistogramComputer(TdigestComputer):
    """Computer for the histogram statistic."""

    stat_key = "histogram"

    def __init__(
        self, bins: int, range_: Optional[Tuple[float, float]], **kwargs
    ) -> None:
        super().__init__(**kwargs)
        self.bins = bins
        self.range_ = range_

    def finalize(
        self,
        cum: "TdigestComputer.Cumulative",
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[Tuple[np.ndarray, np.ndarray]]:
        if MPI_LAUNCHED:
            logger.debug("Finalize function: finalize_histogram_mpi")
            return finalize_histogram_mpi(
                cum.tdigest,
                self.bins,
                self.range_,
                data_set_info.spacial_size,
                data_set_info.spacial_shape,
                data_set_info.mask,
            )
        logger.debug("Finalize function: finalize_histogram")
        return finalize_histogram(
            cum.tdigest,
            self.bins,
            self.range_,
            data_set_info.spacial_size,
            data_set_info.spacial_shape,
            workers,
            self.checkpoint_file_for_worker,
            logger,
            data_set_info.mask,
        )

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: "TdigestComputer.Cumulative",
    ) -> Tuple[xr.DataArray, xr.DataArray]:
        """Create wireframes for histogram bin counts and bin edges."""
        return (
            wireframe.expand_dims(dim={"bin_count": self.bins}, axis=1),
            wireframe.expand_dims(dim={"bin_edges": self.bins + 1}, axis=1),
        )

    @classmethod
    def from_request(cls, request: Request) -> HistogramComputer:
        return cls(
            bins=request.bins,
            range_=request.range,
            compression=request.compression,
            checkpoint_filepath=request.checkpoint_filepath,
            checkpoint_file_for_worker=request.checkpoint_file_for_worker,
            variable=request.variable,
            stat_value=str(request.stat),
        )
