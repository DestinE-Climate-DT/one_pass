"""
One-Pass statistics library

This submodule contains functionality to update and compute different
statistics in a One-Pass fashion, with the aid of the Opa class.

Each of the modules in one_pass.statistics.library corresponds to a
supported statistic. The primary API for each statistic is the
``StatComputer`` subclass defined within that module; the class methods
``update``, ``finalize``, and ``build_wireframe`` encapsulate all
statistic-specific logic.

The function names and signatures follow a specific pattern, which
seeks to provide clear meaning and structure throughout this library.


update_<stat>
=============

    These functions provide the update functionality of one step.
    They take in the Opa instance and the chunked data, and perform an update.
    Note that they may update the opa.statistics.cumulative object as a side effect,
    which is typically dependent on the concrete statistic.
    However, the time update, common to all streamed statistics happens outside
    of these functions.

    Arguments
    ---------
        opa : Opa
            Opa instance
        data_source : xr.DataArray
            chunked data. It consists of a xr.DataArray with the
            time, longitude, latitude
            Calling data_source.values necessarily returns a 3-D np.ndarray
        weight: int
            Size of the temporal dimension of the incoming data_source.
    Returns
    -------
        np.ndarray
            aggregated data


finalize_<stat>
===============

    These functions provide the functionality to compute arrays after the statistic is
    wrapped-up, i.e. after the aggregation period has finalized. This turns intermediate
    representations in opa.stastics.cumulative into final data arrays.

    Arguments
    ---------
        opa : Opa
            Opa instance
    Returns
    -------
        np.ndarray or tuple of np.ndarrays
            Finalized data. It is a tuple in the case of histogram, which has bins and edges.


transform_<stat>
==============

    These functions perform transformation on finalized arrays. They serve as helpers
    while converting the finalized numpy arrays into the xr.Dataset objects that the
    OPA outputs.
"""

from .base import BaseCumulative, StatComputer
from .utils import get_memmap_path, get_now_str, make_attr
from .histogram import HistogramComputer
from .iams import IamsComputer, calculate_iams
from .max import MaxComputer
from .mean import MeanComputer, two_pass_mean
from .mdc import MdcComputer
from .min import MinComputer, MinMaxComputer
from .percentile import PercentileComputer
from .std import StdComputer
from .sum import SumComputer
from .tdigest import initialise as initialise_tdigest
from .tdigest.update import TdigestComputer
from .threshold import ThreshExceedComputer
from .variance import VarBaseComputer, VarComputer, two_pass_var

__all__ = [
    # Utilities
    "get_memmap_path",
    "get_now_str",
    "make_attr",
    # Base
    "BaseCumulative",
    "StatComputer",
    # Computers
    "HistogramComputer",
    "IamsComputer",
    "MaxComputer",
    "MeanComputer",
    "MdcComputer",
    "MinComputer",
    "MinMaxComputer",
    "PercentileComputer",
    "StdComputer",
    "SumComputer",
    "TdigestComputer",
    "ThreshExceedComputer",
    "VarBaseComputer",
    "VarComputer",
    # Helpers / utilities kept for backward compatibility
    "calculate_iams",
    "initialise_tdigest",
    "two_pass_mean",
    "two_pass_var",
]
