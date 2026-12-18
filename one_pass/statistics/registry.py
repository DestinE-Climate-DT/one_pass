"""Registry for statistic computers.

This module provides :class:`StatRegistry`, a lightweight mapping from stat-key
strings to :class:`~one_pass.statistics.library.base.StatComputer` subclasses.
:class:`StatRegistry` implements a singleton pattern (``StatRegistry()`` always
returns the same instance), and the module-level :data:`stat_registry` reference
is pre-populated with all built-in statistics.

Users can extend OPA with their own statistics by subclassing
:class:`~one_pass.statistics.library.base.StatComputer` and registering the new
class with :data:`stat_registry` before creating a
:class:`~one_pass.request.Request`::

    from one_pass import stat_registry
    from one_pass.statistics.library import StatComputer, BaseCumulative

    class MyComputer(StatComputer):
        stat_key = "my_stat"
        ...

    stat_registry.register(MyComputer)
    # or with an explicit key:
    stat_registry.register(MyComputer, key="my_stat")

The :func:`~one_pass.statistics.computers.make_stat_computer` factory and the
full :class:`~one_pass.opa.Opa` pipeline will then recognise ``stat="my_stat"``
in any :class:`~one_pass.request.Request`.
"""

from __future__ import annotations

from enum import Enum
from typing import ClassVar, Dict, Iterator, Optional, Type, TYPE_CHECKING

if TYPE_CHECKING:
    from one_pass.statistics.library.base import StatComputer


def _normalize_key(key: object) -> str:
    """Return the plain string value for any stat key.

    :class:`~one_pass.options.StatKey` members (and any other ``Enum``
    subclass) are converted to their ``.value`` to guarantee that
    ``get("mean")`` and ``get(StatKey.MEAN)`` always address the same entry.
    Plain strings are returned unchanged via ``str()``.
    """
    if isinstance(key, Enum):
        return key.value  # type: ignore[return-value]
    return str(key)


class StatRegistry:
    """Registry mapping stat-key strings to :class:`StatComputer` subclasses.

    The registry is keyed on plain strings. Because
    :class:`~one_pass.options.StatKey` inherits from :class:`str`, existing
    ``StatKey`` members are normalised to their string values and stored
    transparently::

        registry.register(MeanComputer, key=StatKey.MEAN)  # stored as "mean"
        registry.register(MeanComputer, key="mean")         # same entry

    Parameters
    ----------
    None

    Examples
    --------
    Register a custom computer and then look it up:

    >>> from one_pass import stat_registry
    >>> stat_registry.register(MyComputer, key="my_stat")
    >>> cls = stat_registry.get("my_stat")
    """

    _instance: ClassVar[Optional["StatRegistry"]] = None

    def __new__(cls) -> "StatRegistry":
        # Enforce singleton: StatRegistry() always returns the same instance.
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            # Initialise storage immediately to keep methods safe even before __init__.
            cls._instance._map = {}  # type: ignore[attr-defined]
            cls._instance._did_init = False  # type: ignore[attr-defined]
        return cls._instance

    def __init__(self) -> None:
        # Because this is a singleton, __init__ may run multiple times; only
        # initialise internal state once.
        if getattr(self, "_did_init", False):
            return
        self._map: Dict[str, Type[StatComputer]] = getattr(self, "_map", {})
        self._did_init = True

    @classmethod
    def instance(cls) -> "StatRegistry":
        """Return the singleton :class:`StatRegistry` instance."""
        return cls()

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(
        self,
        computer_cls: Type[StatComputer],
        key: Optional[str] = None,
        *,
        force: bool = False,
    ) -> None:
        """Register a :class:`StatComputer` subclass under the given key.

        If *key* is omitted, the class attribute ``computer_cls.stat_key`` is
        used instead.  If neither is available, :class:`ValueError` is raised.

        Parameters
        ----------
        computer_cls : type[StatComputer]
            The concrete subclass to register.
        key : str, optional
            The stat-key string (e.g. ``"my_stat"``).  Case-sensitive.
            Defaults to ``computer_cls.stat_key`` when not provided.
        force : bool, default False
            If *False* (the default) and the key already exists in the
            registry, :class:`ValueError` is raised.  Pass ``force=True`` to
            silently overwrite an existing entry.

        Raises
        ------
        ValueError
            If no key can be determined, or if the key is already registered
            and *force* is ``False``.
        TypeError
            If *computer_cls* is not a class.

        Examples
        --------
        Register using the class-level ``stat_key`` attribute:

        >>> class MyComputer(StatComputer):
        ...     stat_key = "my_stat"
        ...
        >>> stat_registry.register(MyComputer)

        Register with an explicit key (overrides ``stat_key``):

        >>> stat_registry.register(MyComputer, key="alias_stat")
        """
        if not isinstance(computer_cls, type):
            raise TypeError(
                f"computer_cls must be a class, got {type(computer_cls).__name__!r}."
            )

        if key is None:
            key = getattr(computer_cls, "stat_key", None)
            if key is None:
                raise ValueError(
                    f"Cannot register {computer_cls.__name__!r} without a key. "
                    "Either pass the `key` argument or define a `stat_key` "
                    "class attribute on the computer."
                )

        key = _normalize_key(key)

        if key in self._map and not force:
            raise ValueError(
                f"A computer is already registered under key {key!r} "
                f"({self._map[key].__name__!r}). "
                "Pass force=True to overwrite."
            )

        self._map[key] = computer_cls

    # ------------------------------------------------------------------
    # Lookup
    # ------------------------------------------------------------------

    def get(self, key: str) -> Type[StatComputer]:
        """Return the :class:`StatComputer` subclass for the given key.

        Parameters
        ----------
        key : str
            The stat-key string (e.g. ``"mean"`` or a
            :class:`~one_pass.options.StatKey` member, which is a ``str``
            subclass).

        Returns
        -------
        type[StatComputer]
            The registered computer class.

        Raises
        ------
        KeyError
            If no computer is registered under *key*, with a message listing
            all currently available keys.
        """
        key_str = _normalize_key(key)
        try:
            return self._map[key_str]
        except KeyError:
            available = ", ".join(sorted(self._map))
            raise KeyError(
                f"No StatComputer registered for stat {key_str!r}. "
                f"Available stats: {available}. "
                "Register a custom computer with "
                "`stat_registry.register(MyComputer, key='my_stat')` "
                "before creating a Request."
            ) from None

    # ------------------------------------------------------------------
    # Container protocol helpers
    # ------------------------------------------------------------------

    def __contains__(self, key: object) -> bool:
        return _normalize_key(key) in self._map

    def __len__(self) -> int:
        return len(self._map)

    def __iter__(self) -> Iterator[str]:
        return iter(self._map)

    def __repr__(self) -> str:
        keys = ", ".join(sorted(self._map))
        return f"StatRegistry([{keys}])"

    # ------------------------------------------------------------------
    # Read-only view helpers
    # ------------------------------------------------------------------

    def keys(self):
        """Return the registered stat-key strings."""
        return self._map.keys()

    def items(self):
        """Return (key, computer_cls) pairs."""
        return self._map.items()


#: Module-level singleton instance.  Pre-populated in
#: :mod:`one_pass.statistics.computers` with all built-in statistics.
#: Import this instance to register custom computers::
#:
#:     from one_pass import stat_registry
#:     stat_registry.register(MyComputer)
stat_registry: StatRegistry = StatRegistry()
