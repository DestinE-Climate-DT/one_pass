"""Abstract base class, cumulative state base, and shared helpers for statistic computers."""

# pylint: disable=W0613,R0903,R0913,R0914,R0915,R0917

from __future__ import annotations

from abc import ABC, abstractmethod
from logging import Logger
from typing import ClassVar, Optional, Tuple, TYPE_CHECKING, Union

import numpy as np
import xarray as xr

from one_pass.datasetinfo import DatasetInfo
from one_pass.request import Request

if TYPE_CHECKING:
    from one_pass.time.opa_time import OpaTime


class BaseCumulative:
    """Base class for per-StatComputer cumulative state containers.

    Each concrete ``StatComputer`` subclass defines a nested ``Cumulative``
    class that inherits from this and initialises the appropriate typed
    arrays in ``__init__``.
    """

    def load(self) -> None:
        """Dask-load any ``xr.DataArray`` attributes into memory in place."""
        for val in vars(self).values():
            if isinstance(val, xr.DataArray):
                val.load()


class StatComputer(ABC):
    """Abstract base class for statistic-specific computation strategies.

    Subclasses are created via
    :func:`~one_pass.statistics.computers.make_stat_computer` and stored on
    the ``Opa`` instance as ``self.stat_computer``.

    Each concrete subclass lives in the corresponding
    ``one_pass.statistics.library`` submodule and encapsulates four
    responsibilities:

    1. **make_cumulative** — create the typed cumulative state for this stat.
    2. **update** — absorb one incoming data chunk into cumulative state.
    3. **finalize** — convert cumulative state into the final array(s).
    4. **build_wireframe** — expand output dimensions for statistics that
       introduce extra axes (percentile, threshold, duration, …).

    **Extending OPA with custom statistics**

    To add a custom statistic, subclass :class:`StatComputer`, implement all
    four abstract methods, and register the class with the global
    :data:`~one_pass.statistics.registry.stat_registry` before creating a
    :class:`~one_pass.request.Request`::

        from one_pass import stat_registry
        from one_pass.statistics.library import StatComputer, BaseCumulative

        class MyComputer(StatComputer):
            stat_key = "my_stat"

            class Cumulative(BaseCumulative):
                def __init__(self, shape):
                    self.result = np.zeros(shape)

            @classmethod
            def make_cumulative(cls, request, shape):
                return cls.Cumulative(shape)

            def update(self, cum, data_source, time, data_set_info, workers, logger):
                ...

            def finalize(self, cum, data_set_info, workers, logger):
                return cum.result

            @classmethod
            def from_request(cls, request):
                return cls()

        stat_registry.register(MyComputer)

    The :attr:`stat_key` class attribute is used by
    :meth:`~one_pass.statistics.registry.StatRegistry.register` when no
    explicit key is passed.  It is optional for classes that always pass an
    explicit key to ``register``.
    """

    #: Short string that identifies this statistic in a
    #: :class:`~one_pass.request.Request`.  Set this on every concrete
    #: subclass that will be registered via
    #: :meth:`~one_pass.statistics.registry.StatRegistry.register` without an
    #: explicit *key* argument.
    stat_key: ClassVar[Optional[str]] = None

    @classmethod
    @abstractmethod
    def make_cumulative(cls, request: Request, shape: tuple) -> BaseCumulative:
        """Create and return an initialised cumulative state object.

        Parameters
        ----------
        request : Request
            User request configuration (may supply compression, thresh_exceed,
            time_step, etc.).
        shape : tuple
            Shape of the spatial data array (time dim = 1).

        Returns
        -------
        BaseCumulative
            A fully initialised cumulative state ready for ``update`` calls.
        """

    @abstractmethod
    def update(
        self,
        cum: BaseCumulative,
        data_source: xr.DataArray,
        time: OpaTime,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[str]:
        """Update cumulative state in place with a new data chunk.

        Parameters
        ----------
        cum : BaseCumulative
            Cumulative state object; attributes are mutated directly.
        data_source : xr.DataArray
            Incoming data chunk.
        time : OpaTime
            Time-tracking state.
        data_set_info : DatasetInfo
            Dataset metadata (grid size/shape).
        workers : int
            Number of parallel workers.
        logger : Logger
            Logger instance.

        Returns
        -------
        str or None
            For most statistics: always ``None``.
            For tdigest in MP mode: the checkpoint filepath string when it was
            auto-initialised (so the caller can write it to
            ``request.checkpoint_filepath``), otherwise ``None``.
        """

    @abstractmethod
    def finalize(
        self,
        cum: BaseCumulative,
        data_set_info: DatasetInfo,
        workers: int,
        logger: Logger,
    ) -> Optional[Union[np.ndarray, Tuple[np.ndarray, np.ndarray]]]:
        """Compute the final statistic array(s) from cumulative state.

        Returns ``None`` on non-root MPI ranks.
        """

    def build_wireframe(
        self,
        wireframe: xr.DataArray,
        cum: BaseCumulative,
    ) -> Union[xr.DataArray, Tuple[xr.DataArray, xr.DataArray]]:
        """Expand wireframe dimensions for this statistic type.

        Default implementation returns the wireframe unchanged (scalar/
        spatial statistics that need no extra axis).
        """
        return wireframe

    @classmethod
    @abstractmethod
    def from_request(cls, request: Request) -> StatComputer:
        """Construct a computer from a :class:`~one_pass.request.Request`."""
