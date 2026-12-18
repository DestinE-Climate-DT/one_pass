"""Main module for the OPA public interface."""

import os
import pickle
from pathlib import Path
from typing import Dict, Optional, Tuple, Union

import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.engine import OpaComputeEngine
from one_pass.log import get_logger
from one_pass.request import Request
from one_pass.statistics.computers import make_stat_computer
from one_pass.statistics.opa_statistics import OpaStatistics
from one_pass.time import OpaTime
from one_pass.options import StatKey
from one_pass.mpi import check_mp_mpi_conflict
from one_pass.mp import MP_set_context


class Opa:  # pylint: disable=R0902,R0903,R0913,R0917
    """Main OPA class for computing one-pass statistics.

    This class is the user-facing facade.  It wires up all subsystems
    (:class:`~one_pass.request.Request`,
    :class:`~one_pass.time.opa_time.OpaTime`,
    :class:`~one_pass.statistics.opa_statistics.OpaStatistics`,
    :class:`~one_pass.statistics.computers.StatComputer`,
    :class:`~one_pass.datasetinfo.DatasetInfo`) and delegates the actual
    compute pipeline to an
    :class:`~one_pass.engine.OpaComputeEngine`.

    Public interface
    ----------------
    - :meth:`compute` — feed data and obtain statistics.
    - :meth:`checkpoint` — persist current state to disk.
    - :meth:`save_nc` — write finalized statistics to NetCDF.
    - :attr:`result` — access the most recently finalized dataset.
    - :attr:`finalized` — check whether the current period is complete.
    """

    # For zarr compression (temporarily disabled.)
    pickle_limit: int = 3

    def __init__(
        self,
        user_request: Dict,
        keep_checkpoints: bool = False,
        use_zarr: bool = False,
        workers: int = 1,
        logging_level: str = "INFO",
        as_float32: bool = False,
        logging_file: Optional[str] = None,
    ):
        """Initialize the OPA instance.

        Parses the user request, constructs all subsystems, and wraps them
        in an :class:`~one_pass.engine.OpaComputeEngine`.  If a checkpoint
        file already exists on disk, the engine state is restored from it.

        Parameters
        ----------
        user_request : dict
            Dictionary containing the user data request configuration.
            Parsed into a :class:`~one_pass.request.Request` dataclass.
        keep_checkpoints : bool, default False
            Whether to keep checkpoint files after computation completes.
        use_zarr : bool, default False
            Zarr compression is currently disabled; passing ``True`` raises
            :exc:`NotImplementedError`.
        workers : int, default 1
            Number of workers to use for parallel computation.
        logging_level : str, default "INFO"
            Logging level.  Options: ``'DEBUG'``, ``'INFO'``, ``'WARNING'``,
            ``'ERROR'``, ``'CRITICAL'``.
        as_float32 : bool, default False
            Downcast output arrays to float32 before saving.
        logging_file : str, optional
            File path for logging output.  If ``None``, logs to console.

        Notes
        -----
        The engine holds:

        - ``request`` : Request dataclass containing user configuration.
        - ``dataset_info`` : DatasetInfo dataclass for incoming data.
        - ``time`` : OpaTime class for time attributes and management.
        - ``statistics`` : OpaStatistics class for rolling statistics.
        - ``logger`` : Logger instance for OPA logs.
        """
        self.logger = get_logger(
            self.__class__.__name__,
            logging_level=logging_level,
            filename=logging_file,
        )

        request = Request.parse(user_request, self.logger)

        if use_zarr:
            raise NotImplementedError(
                "Zarr compression temporarily disabled. Please, use use_zarr=False"
            )

        check_mp_mpi_conflict(workers)
        if workers > 1 and not request.checkpoint:
            raise ValueError(
                "Multiple workers (workers > 1) require checkpointing to be enabled. "
                "Please set checkpoint=True in the request when using workers > 1."
            )
        if workers > 1:
            MP_set_context(workers)

        dataset_info = _make_dataset_info(request)

        if request.stat == StatKey.RAW:
            # For RAW stat the pipeline short-circuits in _preprocess before
            # touching time / statistics / stat_computer, so they are None.
            self.engine = OpaComputeEngine(
                request=request,
                time=None,
                statistics=None,
                stat_computer=None,
                dataset_info=dataset_info,
                workers=workers,
                logger=self.logger,
                as_float32=as_float32,
                keep_checkpoints=keep_checkpoints,
            )
        else:
            time = OpaTime(request, self.logger)
            statistics = OpaStatistics(self.logger)
            stat_computer = make_stat_computer(request)

            self.engine = OpaComputeEngine(
                request=request,
                time=time,
                statistics=statistics,
                stat_computer=stat_computer,
                dataset_info=dataset_info,
                workers=workers,
                logger=self.logger,
                as_float32=as_float32,
                keep_checkpoints=keep_checkpoints,
            )

            if request.checkpoint:
                self._check_checkpoint()

        self.logger.info("OPA initialized with request: %s", request)

    # ------------------------------------------------------------------
    # Delegation properties — preserve backward-compatible attribute access
    # ------------------------------------------------------------------

    @property
    def request(self) -> Request:
        """Parsed user request configuration."""
        return self.engine.request

    @property
    def time(self) -> OpaTime:
        """Time-tracking state."""
        return self.engine.time

    @property
    def statistics(self) -> OpaStatistics:
        """Rolling statistics storage."""
        return self.engine.statistics

    @property
    def stat_computer(self):
        """Configured computer for the requested statistic type."""
        return self.engine.stat_computer

    @property
    def dataset_info(self) -> DatasetInfo:
        """Metadata about the incoming dataset."""
        return self.engine.dataset_info

    @property
    def workers(self) -> int:
        """Number of parallel workers."""
        return self.engine.workers

    @property
    def as_float32(self) -> bool:
        """Whether output arrays are downcast to float32."""
        return self.engine.as_float32

    @property
    def keep_checkpoints(self) -> bool:
        """Whether checkpoint files are retained after computation."""
        return self.engine.keep_checkpoints

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    @property
    def finalized(self) -> bool:
        """Whether the current statistic period is complete."""
        return self.engine.finalized

    @property
    def result(self):
        """Get the computed result.

        Returns
        -------
        xr.Dataset or tuple of xr.Dataset or None
            The computed statistic result. Returns None if no statistic
            has been finalized yet.

        Warns
        -----
        UserWarning
            If accessing result before statistic computation is finalized.
        """
        return self.engine.result

    @result.setter
    def result(self, value: Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]]):
        self.engine.result = value

    def compute(
        self,
        data_source: Union[xr.DataArray, xr.Dataset],
        bias_adjust: bool = True,
    ) -> Union[
        xr.DataArray,
        xr.Dataset,
        Tuple[xr.DataArray, xr.DataArray],
        None,
        Tuple[None, None],
    ]:
        """Compute one-pass statistics.

        Delegates entirely to
        :meth:`~one_pass.engine.OpaComputeEngine.compute`.

        Parameters
        ----------
        data_source : xr.DataArray or xr.Dataset
            Incoming data.
        bias_adjust : bool, optional
            Whether to apply bias adjustment if configured, by default True.

        Returns
        -------
        xr.Dataset, tuple of xr.Dataset, or None
            The requested statistic once enough data has been accumulated;
            ``None`` otherwise.
        """
        return self.engine.compute(data_source, bias_adjust)

    def checkpoint(self, directory: Optional[str | Path] = None) -> None:
        """Save current OPA state to a checkpoint file.

        Delegates to :meth:`~one_pass.engine.OpaComputeEngine.checkpoint`.
        The engine (which carries all stateful subsystems) is serialized so
        that :meth:`_check_checkpoint` can restore it in a later run.

        Parameters
        ----------
        directory : str or Path, optional
            Directory to save the checkpoint file.  If ``None``, uses the
            directory specified in ``request.checkpoint_filepath``.

        Raises
        ------
        ValueError
            If checkpointing was disabled in the request configuration.

        Examples
        --------
        Save checkpoint to default location from request:

        >>> opa.checkpoint()

        Save checkpoint to custom directory:

        >>> opa.checkpoint(directory="/path/to/custom/checkpoint/dir")
        """
        self.engine.checkpoint(directory)

    def save_nc(self) -> None:
        """Save finalized dataset to NetCDF file.

        Delegates to :meth:`~one_pass.engine.OpaComputeEngine.save_nc`.
        """
        self.engine.save_nc()

    # ------------------------------------------------------------------
    # Checkpoint restore
    # ------------------------------------------------------------------

    def _check_checkpoint(self) -> None:
        """Check for an existing checkpoint file and restore state if found.

        Loads the pickled :class:`~one_pass.engine.OpaComputeEngine` from
        disk and replaces ``self.engine`` with the restored instance,
        allowing computation to resume from where it left off.
        """
        # pylint: disable=W0212

        checkpoint_path = self.engine.request.checkpoint_file

        if os.path.exists(checkpoint_path):
            with open(checkpoint_path, "rb") as brf:
                loaded_engine = pickle.load(brf)
            loaded_engine._result = None
            self.engine = loaded_engine


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _make_dataset_info(request: Request) -> DatasetInfo:
    """Create a :class:`DatasetInfo` appropriate for the given request.

    If the request specifies a mask path, loads the mask from disk and
    pre-populates spatial shape, size, and mask array.  Otherwise returns
    a plain default :class:`DatasetInfo`.

    Parameters
    ----------
    request : Request
        Parsed user request.

    Returns
    -------
    DatasetInfo
        Populated dataset metadata container.
    """
    if request.mask is None:
        return DatasetInfo()
    return DatasetInfo.from_mask(request.mask)
