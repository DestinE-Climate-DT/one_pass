"""Compute engine for one-pass statistics.

This module defines :class:`OpaComputeEngine`, which encapsulates the
stateful compute pipeline extracted from :class:`~one_pass.opa.Opa`.

The engine satisfies the :class:`~one_pass._protocols.OpaComputeContext`
protocol, so all existing helper functions (``update_statistics``,
``create_dataset``, etc.) accept it directly without any changes.

It also owns ``checkpoint`` and ``save_nc`` so that ``_done`` can trigger
I/O without coupling back to ``Opa``.

The free function :func:`data_source_to_data_array` is defined here
(previously it lived in ``opa.py`` and received an ``Opa`` instance).
"""

# pylint: disable=R0902,R0913,R0917

import os
import pickle
from logging import Logger
from pathlib import Path
from typing import Optional, Tuple, Union

from pandas import to_datetime
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.mpi import MPI_LAUNCHED
from one_pass.options import StatKey
from one_pass.request import Request
from one_pass.statistics.bias_correction import bias_adjust as run_bias_adjustment
from one_pass.statistics.computers import StatComputer
from one_pass.statistics.finalize import create_dataset, update_attributes
from one_pass.statistics.opa_statistics import OpaStatistics
from one_pass.statistics.raw_data import check_raw
from one_pass.statistics.update import update_statistics
from one_pass.saving.save_final import save_output_nc
from one_pass.checkpointing.remove_checkpoints import remove_checkpoints
from one_pass.time import OpaTime, validate, split


# ---------------------------------------------------------------------------
# Free helpers
# ---------------------------------------------------------------------------


def data_source_to_data_array(
    data_source: Union[xr.Dataset, xr.DataArray],
    variable: str,
    dataset_info: DatasetInfo,
) -> xr.DataArray:
    """Convert input data to xarray DataArray format.

    If *data_source* is an :class:`xr.Dataset`, extract *variable* and
    store dataset- and variable-level attributes in *dataset_info*.
    If it is already a :class:`xr.DataArray`, store variable-level
    attributes only (dataset attributes are preserved if already set).

    Parameters
    ----------
    data_source : xr.Dataset or xr.DataArray
        Input data.
    variable : str
        Variable name to extract when *data_source* is a Dataset.
    dataset_info : DatasetInfo
        Metadata container updated in place.

    Returns
    -------
    xr.DataArray
        Input data as a DataArray.

    Raises
    ------
    ValueError
        If *variable* cannot be extracted from the Dataset.
    """
    if isinstance(data_source, xr.Dataset):
        dataset_info.dataset_attr = data_source.attrs.copy()
        try:
            data_source = data_source[variable]
            dataset_info.datavar_attr = data_source.attrs.copy()
        except (KeyError, AttributeError) as exc:
            raise ValueError(
                f"Unable to extract variable {variable} from passed Dataset."
            ) from exc
    else:
        if data_source.name is None:
            data_source = data_source.rename(variable)
        dataset_info.datavar_attr = data_source.attrs.copy()
        # On recursive calls, preserve dataset attrs already collected.
        if dataset_info.dataset_attr is None:
            dataset_info.dataset_attr = data_source.attrs.copy()

    return data_source  # type: ignore


def _repr_data_source(
    obj: Union[
        None,
        xr.Dataset,
        xr.DataArray,
        Tuple[None, None],
        Tuple[xr.Dataset, xr.Dataset],
        Tuple[xr.DataArray, xr.DataArray],
    ]
) -> str:
    if obj is None:
        return "None"
    if isinstance(obj, tuple):
        return "(" + ", ".join([_repr_data_source(v) for v in obj]) + ")"
    if isinstance(obj, (xr.Dataset, xr.DataArray)):
        return "{:s} (dims: {:s}; times: [{:s} - {:s}] ({:d}))".format(  # pylint: disable=C0209
            str(obj.__class__.__name__),
            ", ".join(list(obj.sizes)),
            str(obj.time.data[0].astype("datetime64[s]")),
            str(obj.time.data[-1].astype("datetime64[s]")),
            obj.time.size,
        )
    return repr(obj)


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


class OpaComputeEngine:  # pylint: disable=R0903
    """Stateful compute pipeline for one-pass statistics.

    Satisfies :class:`~one_pass._protocols.OpaComputeContext` so that all
    existing helper functions accept it without modification.

    The engine owns:

    - All subsystem state (``request``, ``time``, ``statistics``,
      ``stat_computer``, ``dataset_info``).
    - The ``_result`` buffer together with the ``result`` and ``finalized``
      properties.
    - The full compute pipeline: ``_preprocess``, ``_postprocess``,
      ``_rotate``, ``_done``, ``compute``.
    - ``checkpoint`` and ``save_nc`` I/O methods, keeping ``_done``
      self-contained without coupling back to ``Opa``.

    Parameters
    ----------
    request : Request
        Parsed user request configuration.
    time : OpaTime or None
        Time-tracking state.  ``None`` only when ``request.stat`` is
        :attr:`~one_pass.options.StatKey.RAW`.
    statistics : OpaStatistics or None
        Rolling statistics storage.  ``None`` for RAW stat.
    stat_computer : StatComputer or None
        Configured computer for the requested statistic type.  ``None``
        for RAW stat.
    dataset_info : DatasetInfo
        Metadata about the incoming dataset.
    workers : int
        Number of parallel workers.
    logger : Logger
        Logger instance.
    as_float32 : bool
        Whether to downcast output arrays to float32.
    keep_checkpoints : bool
        Whether to retain checkpoint files after computation completes.
    """

    def __init__(
        self,
        request: Request,
        time: Optional[OpaTime],
        statistics: Optional[OpaStatistics],
        stat_computer: Optional[StatComputer],
        dataset_info: DatasetInfo,
        workers: int,
        logger: Logger,
        as_float32: bool,
        keep_checkpoints: bool,
    ) -> None:
        self.request = request
        self.time = time
        self.statistics = statistics
        self.stat_computer = stat_computer
        self.dataset_info = dataset_info
        self.workers = workers
        self.logger = logger
        self.as_float32 = as_float32
        self.keep_checkpoints = keep_checkpoints
        self._result = None

    # ------------------------------------------------------------------
    # Public properties
    # ------------------------------------------------------------------

    @property
    def finalized(self) -> bool:
        """Whether the current statistic period is complete."""
        return self.time.finalized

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
        if self._result is None:
            self.logger.warning("Accessing result before statistic is finalised.")
        return self._result

    @result.setter
    def result(self, value: Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]]):
        save = self.request.save
        if self._result is not None and not save:
            self.logger.warning(
                "Buffered result is already set and save is not enabled. "
                "Overwriting with new result."
            )
        self.logger.debug("Setting result to %s", _repr_data_source(value))
        self._result = value

    # ------------------------------------------------------------------
    # I/O
    # ------------------------------------------------------------------

    def checkpoint(self, directory: Optional[str | Path] = None) -> None:
        """Save current engine state to a checkpoint file.

        Serializes the engine (which carries all stateful subsystems) to a
        pickle file so that :meth:`~one_pass.opa.Opa._check_checkpoint` can
        restore it in a subsequent run.

        Parameters
        ----------
        directory : str or Path, optional
            Directory to save the checkpoint file.  If ``None``, uses the
            directory specified in ``request.checkpoint_filepath``.

        Raises
        ------
        ValueError
            If checkpointing was disabled in the request configuration
            (``checkpoint=False``).
        """
        if self.request.checkpoint is False:
            raise ValueError(
                "Cannot checkpoint OPA because in request, checkpoint was set to False."
            )

        if directory is None:
            fpath = self.request.checkpoint_file
        else:
            fpath = os.path.join(directory, self.request.checkpoint_name)

        self.logger.info("OPA dump to checkpoint fpath: %s", fpath)

        with open(fpath, "wb") as bf:
            pickle.dump(self, bf, protocol=pickle.HIGHEST_PROTOCOL)

    def save_nc(self) -> None:
        """Save finalized dataset to NetCDF file.

        Notes
        -----
        Only called for computed statistics, not for raw data.
        NetCDF files follow the naming convention
        ``{timestamp}_{variable}_timestep_{timestep}_{stat_freq}_{stat}.nc``.
        """
        directory = self.request.save_filepath
        self.logger.info(
            "Saving finalized dataset to NetCDF file in directory: %s", directory
        )
        save_output_nc(
            self.request.stat,
            self.request.stat_freq,
            self.as_float32,
            self.dataset_info.filename,
            self.request.variable,
            self.request.time_step,
            self.statistics,
            directory=directory,
        )

    # ------------------------------------------------------------------
    # Compute pipeline
    # ------------------------------------------------------------------

    def _done(self):
        """Handle completion of a compute cycle.

        Creates a checkpoint if required and returns the finalized
        statistics when the full output period is complete.

        Returns
        -------
        xr.Dataset or tuple of xr.Dataset or None
            Final computed statistics if the time period is finalized,
            otherwise ``None``.  For histogram statistics, returns a tuple
            of ``(None, None)`` when not yet finalized.
        """
        self.logger.info("Final stage of postprocess")

        # If checkpoint is not enabled, skip.
        # For continuous stats: always checkpoint.
        # For discrete stats: checkpoint only while the period is still open.
        should_checkpoint = self.request.checkpoint and (
            self.time.continuous or not self.time.finalized
        )

        if should_checkpoint:
            self.checkpoint()

        if self.time.finalized:
            return self.result

        return None if self.request.stat != StatKey.HISTOGRAM else (None, None)

    # TODO: Earlier cache attrs of data_source so it doesn't
    # need to be passed down to create_dataset for its attributes
    def _rotate(self, data_source: xr.DataArray) -> None:
        """Finalize the current statistic and prepare for the next period.

        Called when the current statistic period is complete.

        Parameters
        ----------
        data_source : xr.DataArray
            Used to extract metadata attributes for the final dataset.

        Notes
        -----
        Steps performed:

        1. Update dataset attributes with OPA metadata.
        2. Convert cumulative statistics to final dataset.
        3. Reset time tracking for the next period.
        4. Reset cumulative statistics while keeping finalized results.
        5. Save to NetCDF and remove checkpoints if configured.
        """
        self.logger.info("Starting rotate")

        update_attributes(self)
        added = self.statistics.add_final(
            create_dataset(self, data_source),
            self.time.cur_statistics,
            self.time.num_statistics,
        )
        if added:
            self.time.cur_statistics += 1

        # Reset tracking of timestamps.
        self.time.reset(hard=False)
        self.statistics.reset(hard=False)

        # Checkpoint/save/cleanup only once all recursive calls are done
        # (i.e., only when the full output period is finalized).
        if self.time.finalized:
            if not MPI_LAUNCHED and self.workers > 1:
                remove_checkpoints(
                    self.keep_checkpoints, self.request, self.workers, self.logger
                )

            if self.request.save:
                if self.workers == 1 or MPI_LAUNCHED:
                    remove_checkpoints(
                        self.keep_checkpoints, self.request, self.workers, self.logger
                    )
                self.save_nc()
            self.result = self.statistics.get_final()
            self.time.reset(hard=True)
            self.statistics.reset(hard=True)

    def _preprocess(
        self,
        data_source: Union[xr.DataArray, xr.Dataset],
        bias_adjust: bool = True,
    ):
        """Preprocess incoming data before statistical computation.

        Parameters
        ----------
        data_source : xr.DataArray or xr.Dataset
            Input data to preprocess.
        bias_adjust : bool, default True
            Whether to apply bias adjustment if configured in the request.

        Returns
        -------
        tuple
            Three-element tuple ``(abort, current_data, carryover_data)``:

            abort : bool
                If ``True``, computation should be halted (data already
                seen or raw output).
            current_data : xr.DataArray or None
                Data to be processed in this cycle.
            carryover_data : xr.DataArray or None
                Data that extends beyond current period, to be processed
                recursively.
        """
        self.logger.info(
            "Starting preprocess with %d time steps", data_source.time.size
        )
        stat = self.request.stat

        data_source = data_source_to_data_array(
            data_source, self.request.variable, self.dataset_info
        )

        if bias_adjust and self.request.bias_adjust:
            data_source = run_bias_adjustment(data_source, self.request)

        if stat == StatKey.RAW:
            return (
                True,
                check_raw(
                    data_source,
                    self.request.variable,
                    self.request.save,
                    self.request.save_filepath,
                    self.as_float32,
                ),
                None,
            )

        data, already_seen, to_init = validate(self.time, data_source, self.logger)

        if already_seen:
            return True, data, None

        if not to_init and not self.time.initialized:
            self.logger.debug(
                "Skipping data - no valid start point found for %s statistic. "
                "Waiting for data that aligns with the statistic period.",
                self.request.stat_freq.value,
            )
            return True, None, None

        # TODO: Should be higher up?
        # Validate spatial dimensions of data (also validates against mask when present).
        if self.dataset_info.spacial_shape is not None:
            tail = data_source.tail(time=1)
            if tail.shape != self.dataset_info.spacial_shape:
                # Allow extra singleton spatial dims in the data (e.g. a height
                # level of size 1) not represented in the mask/established shape.
                effective_shape = tuple(
                    s for dim, s in tail.sizes.items() if s != 1 or dim == "time"
                )
                if effective_shape != self.dataset_info.spacial_shape:
                    raise ValueError(
                        f"Incoming data shape ({tail.shape}) does not match "
                        f"required spacial shape ({self.dataset_info.spacial_shape})."
                    )
                self.logger.warning(
                    "Incoming data has extra singleton spatial dimension(s) not "
                    "represented in the expected spatial shape. "
                    "Accepting data with shape %s against expected %s.",
                    tail.shape,
                    self.dataset_info.spacial_shape,
                )

        if not self.time.initialized and to_init:
            self.time.initialize(to_datetime(data.time.data[0]))

        if not self.statistics.initialized and to_init:
            init_result = self.statistics.initialize(
                data, self.request, self.time, self.dataset_info, self.stat_computer
            )
            self.dataset_info.spacial_shape = init_result.shape
            self.dataset_info.spacial_size = init_result.size
            self.dataset_info.filename = init_result.filename

        current, carryover = split(self.time, data, self.logger)

        return False, current, carryover

    def _postprocess(
        self,
        finalized: bool,
        data_source: xr.DataArray,
        carryover: Optional[xr.DataArray],
    ):
        """Post-process after updating statistics.

        Parameters
        ----------
        finalized : bool
            If ``True``, the current statistic period is complete.
        data_source : xr.DataArray
            The data source used for metadata in dataset creation.
        carryover : xr.DataArray or None
            Remaining data beyond the current period; triggers recursion
            when not ``None``.

        Returns
        -------
        xr.Dataset or tuple of xr.Dataset or None
            Finalized statistics if all processing is complete, otherwise
            ``None``.
        """
        self.logger.info(
            "Starting postprocess with %d time steps", data_source.time.size
        )

        # If current statistic period is fulfilled, rotate:
        #   (1) output_freq == stat_freq  → single data point per output
        #   (2) output_freq > stat_freq   → accumulate until num_statistics reached
        if finalized:
            self._rotate(data_source)

        self.logger.debug(
            "_postprocess:opa.time.finalized: %s, arg finalized: %s",
            self.time.finalized,
            finalized,
        )

        if carryover is None:
            return self._done()

        if self.time.finalized and not self.request.save:
            # TODO: Check in _preprocess, and here only have an assert
            self.logger.warning(
                "Incoming data spans after output frequency but 'save' was set to False. "
                "Refusing to continue aggregation, since that would result in loss of data. "
                "Unprocessed time steps: %s",
                carryover.time.size,
            )
            return self._done()

        self.logger.debug(
            "Recursively processing carryover data. "
            "Incoming data spanned the end of the statistic so Opa "
            "has been called internally with the remaining %s time stamps.",
            carryover.time.size,
        )

        return self.compute(carryover)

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

        Preprocesses the data, updates the rolling statistics, and
        post-processes (rotating, saving, checkpointing) as needed.

        Parameters
        ----------
        data_source : xr.DataArray or xr.Dataset
            Incoming data.  Must be either an :class:`xr.Dataset` or an
            :class:`xr.DataArray`.
        bias_adjust : bool, optional
            Whether to apply bias adjustment when configured in the
            request.  Set to ``False`` on recursive calls to avoid
            re-adjusting carry-over data.

        Returns
        -------
        xr.Dataset, tuple of xr.Dataset, or None
            The requested statistic over the specified time frequency once
            enough data has been accumulated; ``None`` otherwise.
        """
        self.logger.info(  # pylint: disable=W1203
            f"Starting compute (with{'out' if not MPI_LAUNCHED else ''} MPI)",
        )
        self.logger.info("Input data source: %s", _repr_data_source(data_source))

        abort, data_source, carryover = self._preprocess(data_source, bias_adjust)

        if abort:
            return data_source

        self.logger.info(
            "Updating statistics with chunked data with %d time steps",
            data_source.time.size,
        )
        finalized = update_statistics(self, data_source)

        return self._postprocess(finalized, data_source, carryover)
