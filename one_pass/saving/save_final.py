"""Functions for saving finalized statistics to NetCDF files."""

import os
from pathlib import Path
from typing import Optional

import numpy as np

from one_pass.options import StatKey, FrequencyKey
from one_pass.mpi import MPI_LAUNCHED, MPI_RANK
from one_pass.statistics.opa_statistics import OpaStatistics


def save_output_nc(
    stat: StatKey,
    stat_freq: FrequencyKey,
    as_float32: bool,
    base_filename: str,
    variable: str,
    time_step: int,
    statistics: OpaStatistics,
    directory: Optional[str | Path] = None,
):
    """Save computed statistics to NetCDF file.

    Parameters
    ----------
    stat : StatKey
        The statistic type (e.g. MEAN, STD, HISTOGRAM).
    stat_freq : FrequencyKey
        The output frequency (e.g. DAILY, MONTHLY).
    as_float32 : bool
        Whether to downcast float64 variables to float32 before writing.
    base_filename : str
        Timestamp-based filename stem derived from the dataset.
    variable : str
        Variable name, included in the output filename.
    time_step : int
        Timestep size, included in the output filename.
    statistics : OpaStatistics
        Statistics instance providing ``get_final()`` output datasets.
    directory : str or Path, optional
        Directory in which to write the file(s).

    Notes
    -----
    For histogram statistics two files are saved:
    - ``*_bin_counts.nc``
    - ``*_bin_edges.nc``

    In MPI mode only rank 0 performs the actual write.
    """
    if MPI_LAUNCHED and MPI_RANK != 0:
        return

    filename_stem = (
        f"{base_filename}_{variable}_"
        f"timestep_{time_step}_"
        f"{stat_freq.value}_{stat.value}"
    )

    if stat == StatKey.HISTOGRAM:
        suffixes = ("_bin_counts.nc", "_bin_edges.nc")
        for dm, suffix in zip(statistics.get_final(), suffixes):
            if as_float32:
                for var_name in dm.data_vars:
                    if dm[var_name].dtype == np.float64:
                        dm[var_name] = dm[var_name].astype(np.float32)
            path = os.path.join(directory, filename_stem + suffix)
            dm.to_netcdf(path=path, mode="w")

    else:
        path = os.path.join(directory, filename_stem + ".nc")
        dm = statistics.get_final()
        if as_float32:
            for var_name in dm.data_vars:
                if dm[var_name].dtype == np.float64:
                    dm[var_name] = dm[var_name].astype(np.float32)
        dm.to_netcdf(path=path, mode="w")
        dm.close()
