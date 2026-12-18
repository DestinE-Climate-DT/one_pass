"""Main update function for rolling statistics computation.

This module dispatches incoming data to the appropriate statistic-specific
update function via a :class:`~one_pass.statistics.computers.StatComputer`
instance.  All branching on ``StatKey`` has been removed; the computer
encapsulates the per-statistic logic.
"""

import pandas as pd
import xarray as xr

from one_pass._protocols import OpaComputeContext


def update_statistics(
    opa: OpaComputeContext,
    data_source: xr.DataArray,
) -> bool:
    """Update rolling statistics with new data.

    Delegates the statistic-specific work to ``stat_computer.update()``,
    which mutates ``statistics.cumulative`` in place, and advances the
    time counter.

    Parameters
    ----------
    opa : Opa
        Opa instance whose methods are read:
            stat_computer : StatComputer
            request : Request
            time : OpaTime
            statistics : OpaStatistics
            data_set_info : DatasetInfo
            workers : int
            logger : Logger
    data_source : xr.DataArray
        Incoming data chunk to incorporate into statistics.

    Returns
    -------
    bool
        ``True`` if the statistic period is now complete (finalized),
        ``False`` if more data is needed.
    """
    timestamp_list = [pd.to_datetime(t) for t in data_source.time.data]
    weight = len(timestamp_list)
    timesteps_left = opa.time.n_data - opa.time.count

    assert timesteps_left > 0, "Attempting to update statistic with no timesteps left."
    assert (
        weight <= timesteps_left
    ), "Update function has too much data on temporal domain."

    cum = opa.statistics.cumulative

    checkpoint_filepath = opa.stat_computer.update(
        cum, data_source, opa.time, opa.dataset_info, opa.workers, opa.logger
    )

    # Propagate auto-assigned checkpoint directory (tdigest MP mode only)
    if checkpoint_filepath is not None:
        opa.request.checkpoint_filepath = checkpoint_filepath

    opa.logger.debug(
        "Statistic has just been updated with %s time stamps. \n"
        "It has completed %s out of the %s required to fill "
        "the statistic.",
        weight,
        opa.time.count,
        opa.time.n_data,
    )

    opa.time.update(weight, timestamp_list[-1])

    return weight == timesteps_left
