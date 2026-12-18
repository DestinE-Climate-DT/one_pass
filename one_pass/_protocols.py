"""Structural protocols for OPA's free-standing helper functions.

These protocols replace concrete class annotations in functions that only
need a subset of the compute context interface.  Using a ``Protocol``
instead of a concrete class:

- Makes the required interface explicit and narrower (each function only
  declares what it actually uses).
- Allows unit-testing helper functions with simple stub objects instead of
  constructing a full :class:`~one_pass.engine.OpaComputeEngine` instance.
- Avoids circular imports between subsystem modules.

Usage
-----
Replace concrete-class annotations in helper modules with the narrowest
protocol that covers what the function accesses::

    # statistics/update.py, statistics/finalize.py, saving/save_final.py, …
    from one_pass._protocols import OpaComputeContext

    def update_statistics(opa: OpaComputeContext, data_source): ...

The primary implementor of this protocol is
:class:`~one_pass.engine.OpaComputeEngine`.
"""

from logging import Logger
from typing import Protocol, runtime_checkable, TYPE_CHECKING

if TYPE_CHECKING:
    from one_pass.datasetinfo import DatasetInfo
    from one_pass.request import Request
    from one_pass.time.opa_time import OpaTime
    from one_pass.statistics.opa_statistics import OpaStatistics
    from one_pass.statistics.computers import StatComputer


@runtime_checkable
class OpaComputeContext(Protocol):
    """Minimal interface consumed by OPA's free-standing helper functions.

    Every function in ``statistics/``, ``saving/``, and ``checkpointing/``
    that currently takes ``opa: Opa`` only accesses the attributes listed here.
    Annotating with this Protocol instead of ``Opa`` documents the contract
    precisely and decouples those modules from the concrete ``Opa`` class.

    Attributes
    ----------
    request : Request
        Immutable user request configuration.
    time : OpaTime
        Time-tracking state for the current computation.
    statistics : OpaStatistics
        Rolling statistics storage and computation manager.
    stat_computer : StatComputer
        Configured computer for the requested statistic type.
    dataset_info : DatasetInfo
        Mutable metadata about the incoming dataset.
    logger : Logger
        Logger for this computation context.
    workers : int
        Number of parallel workers (1 for serial execution).
    keep_checkpoints : bool
        Whether to retain checkpoint files after computation completes.
    as_float32 : bool
        Whether to downcast output arrays to float32.
    """

    # pylint: disable=R0903

    request: "Request"
    time: "OpaTime"
    statistics: "OpaStatistics"
    stat_computer: "StatComputer"
    dataset_info: "DatasetInfo"
    logger: Logger
    workers: int
    keep_checkpoints: bool
    as_float32: bool
