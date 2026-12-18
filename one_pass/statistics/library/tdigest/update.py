"""Module to handle updating of the TDigest object, based on the current strategy.

Currenty the supported strategies are:
    - Serial
    - Multiprocessing (MP) with shared memory (via temporary NumPy files)
    - MPI (Message Parsing Interface)
"""

# pylint: disable=W0613,R0903,R0913,R0917

from __future__ import annotations

import os
import pickle
import tempfile
from logging import Logger
from pathlib import Path
from typing import Callable, List, Optional, Tuple, TYPE_CHECKING

from crick import TDigest
from joblib import Parallel, delayed
import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED, MPI_get_indices
from one_pass.mp import MP_get_indices, MP_set_context
from one_pass.request import Request
from ..base import BaseCumulative, StatComputer
from .initialize import initialise_mpi, initialise_no_mpi

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


def update_serial(
    tdigests: list,
    data_source: xr.DataArray,
    weight: int,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> None:
    """Compute one-pass TDigest update in serial mode (mutates ``tdigests`` in place).

    Parameters
    ----------
    tdigests : list of TDigest
        Current cumulative TDigest objects; modified in place.
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension of incoming data chunk.
    size : int
        Total number of spatial grid points (``spacial_size``).
    """
    assert size is not None

    mask_flat = None if mask is None else np.asarray(mask).ravel()

    if weight == 1:
        # Flatten to (spatial_points,) then (optionally) keep only unmasked points.
        data_source_values = np.reshape(data_source.values, (-1,))
        if mask_flat is not None:
            data_source_values = data_source_values[mask_flat]
        assert int(data_source_values.shape[0]) == size
        for j, tdigest in enumerate(tdigests):
            tdigest.update(data_source_values[j])
    else:
        # data_source.values -> (weight, spatial_points), then filter columns by mask.
        data_source_values = np.reshape(data_source.values, (weight, -1))
        if mask_flat is not None:
            data_source_values = data_source_values[:, mask_flat]
        assert int(data_source_values.shape[1]) == size
        for j, tdigest in enumerate(tdigests):
            tdigest.update(data_source_values[:, j])


def _get_shm_data_path(variable: str, stat_value: str) -> Path:
    """Get path for shared memory data file."""
    filename = f"opa_shm_{variable}_{stat_value}_{os.getpid()}.npy"
    shm_dir = Path("/dev/shm")
    # Some CI/container environments mount /dev/shm but do not grant write
    # permissions. Fall back to the system temp directory in that case.
    if shm_dir.exists() and shm_dir.is_dir() and os.access(shm_dir, os.W_OK):
        return shm_dir / filename
    return Path(tempfile.gettempdir()) / filename


def _write_data_to_shm(
    data_source: xr.DataArray,
    weight: int,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray],
    variable: str,
    stat_value: str,
) -> Path:
    """Write raw NumPy data to a shared-memory-backed file.

    Stores the underlying NumPy array with shape ``(weight, size)`` directly,
    avoiding unnecessary copying or reshaping. Workers will memory-map and slice
    this array to read only their portion.

    Parameters
    ----------
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension.
    size : int
        Total number of spatial grid points.
    variable : str
        Variable name (used in the filename).
    stat_value : str
        Statistic name (used in the filename).

    Returns
    -------
    Path
        Path to the written ``.npy`` file.
    """
    shm_path = _get_shm_data_path(variable, stat_value)

    data_2d = np.reshape(data_source.values, (weight, -1))
    if mask is not None:
        data_2d = data_2d[:, np.asarray(mask).ravel()]
    assert int(data_2d.shape[1]) == size
    try:
        with open(shm_path, "wb") as f:
            np.save(f, data_2d, allow_pickle=False)
    except PermissionError:
        # Last-resort fallback for environments where /dev/shm exists but
        # cannot be written to.
        shm_path = Path(tempfile.gettempdir()) / shm_path.name
        with open(shm_path, "wb") as f:
            np.save(f, data_2d, allow_pickle=False)
    return shm_path


def _worker_update_from_shm(
    worker_id: int,
    n_workers: int,
    size: int,
    weight: int,
    shm_path: str,
    checkpoint_file: str,
    compression: int,
    use_checkpoints: bool,
) -> Tuple[int, int, int]:
    """Worker function that updates TDigests from shared memory.

    Runs in a separate process. Loads checkpoint (if enabled and exists),
    reads data from the shared NumPy array, updates TDigests, and saves
    the checkpoint.
    """
    MP_set_context(n_workers, worker_id)

    start_index, end_index = MP_get_indices(size, n_workers, worker_id)
    local_size = end_index - start_index

    if local_size == 0:
        return worker_id, start_index, end_index

    if use_checkpoints and os.path.exists(checkpoint_file):
        with open(checkpoint_file, "rb") as f:
            local_tdigests = pickle.load(f)
        if len(local_tdigests) != local_size:
            raise RuntimeError(
                f"Loaded checkpoint has wrong size: expected {local_size}, "
                f"got {len(local_tdigests)}. Checkpoint file: {checkpoint_file}"
            )
    else:
        local_tdigests = [TDigest(compression=compression) for _ in range(local_size)]

    data_mmap = np.load(shm_path, mmap_mode="r", allow_pickle=False)
    worker_data = data_mmap[:, start_index:end_index]

    for j in range(local_size):
        if weight == 1:
            local_tdigests[j].update(worker_data[0, j])
        else:
            local_tdigests[j].update(worker_data[:, j])

    if use_checkpoints:
        with open(checkpoint_file, "wb") as f:
            pickle.dump(local_tdigests, f, protocol=pickle.HIGHEST_PROTOCOL)

    return worker_id, start_index, end_index


def update_mp(
    data_source: xr.DataArray,
    weight: int,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray],
    workers: int,
    compression: Optional[int],
    checkpoint_filepath: Optional[str],
    checkpoint_file_fn: Callable[[int, int], str],
    logger: Logger,
    variable: str,
    stat_value: str,
) -> Optional[str]:
    """Parallel TDigest update using multiprocessing and shared memory.

    Uses shared memory (NumPy file in /dev/shm) to avoid serialisation
    bottlenecks. Each worker maintains its own TDigest objects, saved to
    separate checkpoint files (one per worker, similar to MPI).

    When ``workers > 1``, checkpoint files are *always* created (even if
    ``checkpoint=False``) to allow gathering tdigests at finalization.
    If ``checkpoint_filepath`` is ``None`` it will be auto-assigned to
    ``/dev/shm`` or the system temp directory; the new path is returned so
    the caller can persist it.

    Parameters
    ----------
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension.
    size : int
        Total number of spatial grid points.
    workers : int
        Number of parallel workers.
    compression : int or None
        TDigest compression parameter.
    checkpoint_filepath : str or None
        Directory for checkpoint files; auto-assigned if ``None``.
    checkpoint_file_fn : callable
        Function ``(worker_id, n_workers) -> str`` that returns the full path
        of the checkpoint file for a given worker.  Should be called *after*
        ``checkpoint_filepath`` is known (i.e. after auto-assignment below).
    logger : Logger
        Logger instance.
    variable : str
        Variable name (for the shared-memory filename).
    stat_value : str
        Statistic name (for the shared-memory filename).

    Returns
    -------
    str or None
        The auto-assigned checkpoint filepath if it was ``None`` on entry,
        otherwise ``None`` (caller's filepath was already set).
    """
    effective_compression = compression if compression is not None else 1

    new_checkpoint_filepath: Optional[str] = None
    if checkpoint_filepath is None:
        shm_dir = Path("/dev/shm")
        new_checkpoint_filepath = (
            str(shm_dir)
            if (shm_dir.exists() and shm_dir.is_dir())
            else tempfile.gettempdir()
        )
        checkpoint_filepath = new_checkpoint_filepath

    shm_path = _write_data_to_shm(data_source, weight, size, mask, variable, stat_value)

    try:
        worker_args = [
            (
                worker_id,
                workers,
                size,
                weight,
                str(shm_path),
                checkpoint_file_fn(worker_id, workers),
                effective_compression,
                True,  # always use checkpoints in MP mode
            )
            for worker_id in range(workers)
        ]

        results = Parallel(n_jobs=workers)(
            delayed(_worker_update_from_shm)(*args) for args in worker_args
        )
        logger.debug("MP update completed. %d workers processed data.", len(results))

    finally:
        if shm_path.exists():
            shm_path.unlink()

    return new_checkpoint_filepath


def update_mpi_no_weight(
    tdigests: list,
    data_source: xr.DataArray,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> None:
    """MPI TDigest update for weight == 1 (mutates ``tdigests`` in place).

    Parameters
    ----------
    tdigests : list of TDigest
        Current cumulative TDigest objects; modified in place.
    data_source : xr.DataArray
        Incoming data chunk.
    size : int
        Total number of spatial grid points.
    """
    data_source_values = np.reshape(data_source.values, (-1,))
    if mask is not None:
        data_source_values = data_source_values[np.asarray(mask).ravel()]
    assert int(data_source_values.shape[0]) == size
    start_index, end_index = MPI_get_indices(size)
    for j in range(start_index, end_index):
        tdigests[j].update(data_source_values[j])


def update_mpi_large_weight(
    tdigests: list,
    data_source: xr.DataArray,
    weight: int,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> None:
    """MPI TDigest update for weight > 1 (mutates ``tdigests`` in place).

    Parameters
    ----------
    tdigests : list of TDigest
        Current cumulative TDigest objects; modified in place.
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension.
    size : int
        Total number of spatial grid points.
    """
    data_source_values = np.reshape(data_source.values, (weight, -1))
    if mask is not None:
        data_source_values = data_source_values[:, np.asarray(mask).ravel()]
    assert int(data_source_values.shape[1]) == size
    start_index, end_index = MPI_get_indices(size)
    for j in range(start_index, end_index):
        tdigests[j].update(data_source_values[:, j])


def update_mpi(
    tdigests: list,
    data_source: xr.DataArray,
    weight: int,
    size: int,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> None:
    """MPI TDigest update dispatcher (mutates ``tdigests`` in place).

    Parameters
    ----------
    tdigests : list of TDigest
        Current cumulative TDigest objects; modified in place.
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension.
    size : int
        Total number of spatial grid points.
    """
    if weight == 1:
        update_mpi_no_weight(tdigests, data_source, size, mask)
    else:
        update_mpi_large_weight(tdigests, data_source, weight, size, mask)


def update_no_mpi(
    tdigests: list,
    data_source: xr.DataArray,
    weight: int,
    size: int,
    workers: int,
    compression: Optional[int],
    checkpoint_filepath: Optional[str],
    checkpoint_file_fn: Callable[[int, int], str],
    logger: Logger,
    variable: str,
    stat_value: str,
    mask: Optional[np.ndarray | xr.DataArray] = None,
) -> Optional[str]:
    """Non-MPI TDigest update dispatcher.

    Routes to :func:`update_mp` when ``workers > 1``, otherwise
    :func:`update_serial`.

    Parameters
    ----------
    tdigests : list of TDigest
        Current cumulative TDigest objects (used only in serial mode).
    data_source : xr.DataArray
        Incoming data chunk.
    weight : int
        Length of time dimension.
    size : int
        Total number of spatial grid points.
    workers : int
        Number of parallel workers.
    compression : int or None
        TDigest compression parameter.
    checkpoint_filepath : str or None
        Directory for checkpoint files.
    checkpoint_file_fn : callable
        ``(worker_id, n_workers) -> path`` factory for per-worker checkpoint paths.
    logger : Logger
        Logger instance.
    variable : str
        Variable name (for shared-memory filename).
    stat_value : str
        Statistic name (for shared-memory filename).

    Returns
    -------
    str or None
        Auto-assigned checkpoint filepath (MP mode only), otherwise ``None``.
    """
    if workers > 1:
        return update_mp(
            data_source,
            weight,
            size,
            mask,
            workers,
            compression,
            checkpoint_filepath,
            checkpoint_file_fn,
            logger,
            variable,
            stat_value,
        )
    update_serial(tdigests, data_source, weight, size, mask)
    return None


class TdigestComputer(StatComputer):
    """Shared update logic for PERCENTILE and HISTOGRAM (both use TDigest).

    Concrete subclasses (:class:`~one_pass.statistics.library.percentile.PercentileComputer`
    and :class:`~one_pass.statistics.library.histogram.HistogramComputer`) live in their
    respective modules and supply :meth:`finalize` and :meth:`build_wireframe`.
    """

    class Cumulative(BaseCumulative):
        """Cumulative state for TDigest-based statistics."""

        def __init__(self, shape: tuple, compression: Optional[int]) -> None:
            size = int(np.prod(shape))
            if MPI_LAUNCHED:
                self.tdigest: List[TDigest] = initialise_mpi(size, compression)
            else:
                self.tdigest: List[TDigest] = initialise_no_mpi(size, compression)

    def __init__(
        self,
        compression: Optional[int],
        checkpoint_filepath: Optional[str],
        checkpoint_file_for_worker: Callable[[int, int], str],
        variable: str,
        stat_value: str,
    ) -> None:
        self.compression = compression
        self.checkpoint_filepath = checkpoint_filepath
        self.checkpoint_file_for_worker = checkpoint_file_for_worker
        self.variable = variable
        self.stat_value = stat_value

    @classmethod
    def make_cumulative(
        cls, request: Request, shape: tuple
    ) -> "TdigestComputer.Cumulative":
        return cls.Cumulative(shape, request.compression)

    def update(
        self,
        cum: "TdigestComputer.Cumulative",
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[str]:
        weight = data_source.time.size
        mask = getattr(data_set_info, "mask", None)
        if MPI_LAUNCHED:
            update_mpi(
                cum.tdigest,
                data_source,
                weight,
                data_set_info.spacial_size,
                mask,
            )
            return None
        return update_no_mpi(
            cum.tdigest,
            data_source,
            weight,
            data_set_info.spacial_size,
            workers,
            self.compression,
            self.checkpoint_filepath,
            self.checkpoint_file_for_worker,
            logger,
            self.variable,
            self.stat_value,
            mask,
        )

    # from_request is abstract in StatComputer; concrete subclasses (PercentileComputer,
    # HistogramComputer) implement it with their own extra constructor arguments.
