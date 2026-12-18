""" Initalise statistic attributes for the OPA class"""

from dataclasses import dataclass
from logging import Logger
from typing import Union, Tuple

import numpy as np
import xarray as xr

from one_pass.log import clone_logger
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.options import FrequencyKey
from one_pass.request import Request
from one_pass.saving.create_file_names import create_file_name
from one_pass.datasetinfo import DatasetInfo
from one_pass.time.opa_time import OpaTime
from one_pass.statistics.library.base import BaseCumulative, StatComputer


@dataclass
class StatisticsInitResult:
    """Return value of OpaStatistics.initialize().

    Carries the shape/size metadata and output filename that the caller
    (``Opa``) should store in its ``DatasetInfo``.
    """

    shape: tuple
    size: int
    filename: str


def _validate_mask_coordinates(mask_da: xr.DataArray, data: xr.DataArray):
    """Validate that a data array's spatial coordinates match a mask DataArray.

    Parameters
    ----------
    mask_da : xr.DataArray
        Coordinate-aware mask loaded from a .nc file.
    data : xr.DataArray
        Data array (typically ``data_source_tail``) whose coordinates are checked
        against the mask.

    Raises
    ------
    ValueError
        If a mask dimension is absent from the data coordinates, if the sizes
        differ, or if the coordinate values do not agree within floating-point
        tolerance.
    """
    for dim in mask_da.dims:
        if dim not in data.coords:
            raise ValueError(
                f"Coordinate '{dim}' is present in the mask but not in the data. "
                f"Data coordinates: {list(data.coords)}"
            )
        mask_vals = mask_da.coords[dim].values
        data_vals = data.coords[dim].values
        if len(mask_vals) != len(data_vals):
            raise ValueError(
                f"Coordinate '{dim}' has {len(mask_vals)} values in the mask "
                f"but {len(data_vals)} values in the data. "
                "The mask and data must have identical spatial coordinates."
            )
        if not np.allclose(mask_vals, data_vals, rtol=1e-5, atol=1e-8):
            raise ValueError(
                f"Coordinate '{dim}' values in the mask do not match those of the data. "
                "Please ensure the mask and the input data share identical spatial "
                "coordinates (lat/lon values must agree within floating-point tolerance)."
            )


class OpaStatistics:
    """Manager for OPA cumulative statistics computation and storage.

    This class handles the initialization, computation, and management of
    rolling statistics. All data stored in this class will consume significant
    memory as it maintains cumulative arrays and intermediate results.
    """

    def __init__(self, logger: Logger):
        """Initialize the OpaStatistics instance.

        Parameters
        ----------
        logger : Logger
            Parent logger; a child logger named "OpaStatistics" is cloned from it.

        Attributes
        ----------
        initialized : bool
            Flag indicating whether statistics have been initialized.
        _cumulative : BaseCumulative or None
            Container for rolling statistics arrays.
        _final : xr.Dataset or None
            Final computed statistics ready for output.
        _final2 : xr.Dataset or None
            Second final dataset (used for histogram bin edges).
        """

        self._final = None
        self._final2 = None
        self._cumulative: BaseCumulative | None = None
        self.initialized = False
        self.logger = clone_logger(logger, "OpaStatistics")

    @property
    def cumulative(self) -> BaseCumulative:
        """Access the cumulative statistics container.

        Returns
        -------
        BaseCumulative
            Container with rolling statistics arrays and intermediate results.

        Raises
        ------
        RuntimeError
            If OpaStatistics has not been initialized yet.
        """
        if self._cumulative is None:
            raise RuntimeError("OpaStatistics not initialized.")
        return self._cumulative

    def get_final(self) -> Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]]:
        """Get the finalized dataset(s) from the statistics computation.

        Returns
        -------
        Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]]
            The finalized dataset(s). Returns a single dataset for most statistics,
            or a tuple of two datasets for histogram statistics.

        Raises
        ------
        ValueError
            If no statistic has been finalized yet
        """
        if self._final is None:
            if MPI_LAUNCHED and MPI_RANK != 0:
                return None
            raise ValueError("No statistic has yet been finalised.")
        if self._final2 is None:
            return self._final
        return (self._final, self._final2)

    def reset(self, hard: bool = False):
        """Resets all of the attributes in the class opa.statistics
        to None, as they are no longer needed.

        Attributes
        ------------
        removal_final : bool. If this is true, as default it will also
                remove the final xr.Dataset "final_cum". If false, it
                will leave "final_cum" (and "final2_cum") as these are
                the appended xr.Datasets and are needed in the next
                calls
        """

        self.logger.info("Resetting Opa.statistics (hard=%s)", hard)

        self._cumulative = None
        self.initialized = False
        if hard:
            self._final = None
            self._final2 = None

    def initialize(
        self,
        data_source: xr.DataArray,
        request: Request,
        time: OpaTime,
        dataset_info: DatasetInfo,
        stat_computer: StatComputer,
    ) -> StatisticsInitResult:
        """Initialize data structures for cumulative statistics.

        Sets up the statistics arrays and metadata based on the input data shape.

        Parameters
        ----------
        data_source : xr.DataArray
            Input data used to determine array shapes and initialize metadata.
        request : Request
            The OPA request configuration.
        time : OpaTime
            The current OPA time-tracking instance (needed for filename creation).
        dataset_info : DatasetInfo
            The OPA dataset info object to validate/initialize (including masks).
        stat_computer : StatComputer
            The statistic computer; its ``make_cumulative`` classmethod is called
            to create the typed cumulative state.

        Returns
        -------
        StatisticsInitResult
            Shape metadata and output filename that the caller should store in
            ``Opa.data_set_info``.

        Notes
        -----
        This method:
        - Creates zero-filled arrays with input data shape (time dim = 1)
        - Stores data shape and size information in opa.dataset_info
        - Initializes continuous counting for continuous statistics
        - Sets the filename for output based on time frequency
        - For .npy masks: validates shape and enriches mask with data coordinates
        - For .nc masks: validates that data coordinates match mask coordinates
        """
        data_source_tail = data_source.tail(time=1)
        zeros_shape = np.shape(data_source_tail)

        # Mask handling
        # This must happen before the spacial_shape guard below, so that the
        # shape derived from a mask file takes priority over auto-detection.
        # After this block, dataset_info.mask is always xr.DataArray | None.
        if dataset_info.mask is not None:
            mask = dataset_info.mask
            data_spatial_shape = zeros_shape[1:]  # strip the leading time=1 dim
            mask_spatial_shape = mask.shape
            if data_spatial_shape != mask_spatial_shape:
                # Allow extra singleton spatial dims in the data (e.g. a height
                # level of size 1 not represented in the mask).
                effective_spatial = tuple(s for s in data_spatial_shape if s != 1)
                if effective_spatial != mask_spatial_shape:
                    raise ValueError(
                        f"Mask spatial shape {mask_spatial_shape} does not match the "
                        f"data spatial shape {data_spatial_shape}. "
                        "The mask must cover the same spatial grid as the input data."
                    )
                self.logger.warning(
                    "Data has extra singleton spatial dimension(s) compared to mask. "
                    "Mask shape %s will be broadcast over data spatial shape %s.",
                    mask_spatial_shape,
                    data_spatial_shape,
                )
                # Keep the mask as-is (it may be 2D lat/lon), but ensure the
                # computed outputs reshape using the full incoming data shape.
                dataset_info.spacial_shape = zeros_shape

            if isinstance(mask, np.ndarray):
                # .npy case: enrich the raw bool array with coordinates from data.
                spatial_dims = [d for d in data_source_tail.dims if d != "time"]
                # If data has more spatial dims than the mask (e.g. a singleton
                # height dim), exclude the extras so the DataArray shape matches
                # the underlying numpy array.
                if len(spatial_dims) > mask.ndim:
                    spatial_dims = [
                        d for d in spatial_dims if data_source_tail.sizes[d] != 1
                    ]
                coords = {
                    d: data_source_tail.coords[d]
                    for d in spatial_dims
                    if d in data_source_tail.coords
                }
                dataset_info.mask = xr.DataArray(
                    mask,
                    dims=spatial_dims,
                    coords=coords,
                )
                self.logger.debug(
                    "Converted .npy mask to DataArray with dims %s", spatial_dims
                )
            else:
                # .nc case (already an xr.DataArray): validate coordinates match data
                _validate_mask_coordinates(mask, data_source_tail)
                self.logger.debug("Validated .nc mask coordinates against data")

        if dataset_info.spacial_shape is None or dataset_info.spacial_size is None:
            dataset_info.spacial_shape = zeros_shape
            dataset_info.spacial_size = np.size(data_source_tail)

        self.logger.info("Initializing Opa.statistics with shape %s", str(zeros_shape))

        self.initialized = True
        # Some StatComputers (notably TDigest-based percentiles/histograms) allocate
        # per-spatial-point cumulative state based on the `shape` argument.
        # When a spatial mask is provided, `dataset_info.spacial_size` reflects
        # the number of unmasked points, so we must size the cumulative state
        # to match that count to avoid indexing errors during masked updates.
        cumulative_shape = zeros_shape
        if dataset_info.mask is not None and dataset_info.spacial_size is not None:
            # Local import to avoid circular dependencies at module import time.
            from one_pass.statistics.library.tdigest.update import TdigestComputer

            if isinstance(stat_computer, TdigestComputer):
                cumulative_shape = (int(dataset_info.spacial_size),)

        self._cumulative = stat_computer.make_cumulative(request, cumulative_shape)

        time_word = (
            request.stat_freq
            if request.stat_freq != FrequencyKey.CONTINUOUS
            else request.output_freq
        )
        dataset_info.filename = create_file_name(time, request, time_word=time_word)
        filename = dataset_info.filename

        return StatisticsInitResult(
            shape=dataset_info.spacial_shape,
            size=int(dataset_info.spacial_size),
            filename=filename,
        )

    def add_final(
        self,
        dataset: Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]],
        cur_statistics: int,
        num_statistics: int,
    ) -> bool:
        """Add a finalized dataset to the statistics collection.

        Parameters
        ----------
        dataset : Union[xr.Dataset, Tuple[xr.Dataset, xr.Dataset]]
            The finalized dataset(s) to add. Can be a single dataset or a tuple
            of two datasets (for histogram statistics).
        cur_statistics : int
            Current count of statistics already accumulated (from ``OpaTime``).
        num_statistics : int
            Total number of statistics expected (from ``OpaTime``).

        Returns
        -------
        bool
            ``True`` if the dataset was appended, ``False`` if the addition
            was skipped (would overflow ``num_statistics``). The caller is
            responsible for incrementing ``OpaTime.cur_statistics`` when this
            returns ``True``.

        Notes
        -----
        This method concatenates the dataset to the accumulated final results
        but does **not** modify any time-tracking state. The caller
        (``Opa._rotate``) increments ``cur_statistics`` on the ``OpaTime``
        instance after receiving ``True`` from this method.
        """
        # Guard against accumulating more statistics than expected
        # Comparison is more understandable than chained version (hence the pylint disable)
        # pylint: disable=R1716
        if num_statistics > 0 and cur_statistics >= num_statistics:
            self.logger.warning(
                "Attempted to add statistic %d but only %d expected. Skipping.",
                cur_statistics + 1,
                num_statistics,
            )
            return False

        if isinstance(dataset, tuple):
            # This occurs for histogram
            assert len(dataset) == 2
            self._final = _concat_ds(self._final, dataset[0])
            self._final2 = _concat_ds(self._final2, dataset[1])

        else:
            self._final = _concat_ds(self._final, dataset)

        self.logger.debug(
            "Appended statistic %d out of %d to final dataset",
            cur_statistics + 1,
            num_statistics,
        )
        return True

    def load(self):
        """Dask load in place all elements into memory."""

        if self._cumulative is not None:
            self._cumulative.load()

        if self._final is not None:
            self._final.load()

        if self._final2 is not None:
            self._final2.load()


def _concat_ds(ds1: Union[xr.Dataset, None], ds2: Union[xr.Dataset, None]):
    if ds1 is None:
        # ds2 may be None only in MPI case for RANK > 0.
        return ds2
    # Attributes will be those of ds1.
    concat_ds = xr.concat([ds1, ds2], "time", combine_attrs="override")
    # TODO: This should be the case by design. Simple assert? Remove?
    concat_ds = concat_ds.sortby("time")
    return concat_ds
