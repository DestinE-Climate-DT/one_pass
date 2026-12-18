"""Factory for statistic-specific computation strategies.

Each supported statistic has a dedicated :class:`~one_pass.statistics.library.base.StatComputer`
subclass that lives in the corresponding ``one_pass.statistics.library`` submodule.
This module re-exports those classes and provides the :func:`make_stat_computer`
factory that instantiates the right one for a given
:class:`~one_pass.request.Request`.

The factory delegates to the global
:data:`~one_pass.statistics.registry.stat_registry` so that user-registered
statistics are discovered automatically.  Built-in statistics are registered
here at import time from :data:`_COMPUTER_MAP`.
"""

from one_pass.options import StatKey
from one_pass.request import Request

from one_pass.statistics.library.base import StatComputer
from one_pass.statistics.library.histogram import HistogramComputer
from one_pass.statistics.library.iams import IamsComputer
from one_pass.statistics.library.max import MaxComputer
from one_pass.statistics.library.mean import MeanComputer
from one_pass.statistics.library.mdc import MdcComputer
from one_pass.statistics.library.min import MinComputer
from one_pass.statistics.library.percentile import PercentileComputer
from one_pass.statistics.library.std import StdComputer
from one_pass.statistics.library.sum import SumComputer
from one_pass.statistics.library.threshold import ThreshExceedComputer
from one_pass.statistics.library.variance import VarComputer
from one_pass.statistics.registry import stat_registry


#: Mapping of built-in :class:`~one_pass.options.StatKey` values to their
#: :class:`~one_pass.statistics.library.base.StatComputer` subclasses.
#: Kept for backward compatibility; the canonical dispatch table is
#: :data:`~one_pass.statistics.registry.stat_registry`.
_COMPUTER_MAP: dict[StatKey, type[StatComputer]] = {
    StatKey.MEAN: MeanComputer,
    StatKey.VAR: VarComputer,
    StatKey.STD: StdComputer,
    StatKey.SUM: SumComputer,
    StatKey.MIN: MinComputer,
    StatKey.MAX: MaxComputer,
    StatKey.THRESH_EXCEED: ThreshExceedComputer,
    StatKey.IAMS: IamsComputer,
    StatKey.PERCENTILE: PercentileComputer,
    StatKey.HISTOGRAM: HistogramComputer,
    StatKey.MDC: MdcComputer,
}

# Populate the registry with all built-in computers.
for _key, _cls in _COMPUTER_MAP.items():
    stat_registry.register(_cls, key=_key)


def make_stat_computer(request: Request) -> StatComputer:
    """Construct the appropriate :class:`StatComputer` for the given request.

    Looks up ``request.stat`` in the global
    :data:`~one_pass.statistics.registry.stat_registry`, which is pre-populated
    with all built-in statistics and can be extended by user code.

    Parameters
    ----------
    request : Request
        User request configuration; ``request.stat`` determines which
        subclass is instantiated.

    Returns
    -------
    StatComputer
        A fully configured computer ready to call ``update``/``finalize``.

    Raises
    ------
    ValueError
        If ``request.stat`` is not registered in the registry.
    """
    try:
        cls = stat_registry.get(request.stat)
    except KeyError as exc:
        raise ValueError(str(exc)) from exc
    return cls.from_request(request)
