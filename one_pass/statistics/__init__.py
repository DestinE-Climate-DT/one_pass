"""Statistics computation and management for OPA.

This module provides the core statistical computation functionality including
update algorithms, finalization routines, and raw data handling.
"""

from .raw_data import check_raw
from .finalize import create_dataset, update_attributes
from .update import update_statistics
from .opa_statistics import OpaStatistics

__all__ = [
    "check_raw",
    "create_dataset",
    "update_attributes",
    "update_statistics",
    "OpaStatistics",
]
