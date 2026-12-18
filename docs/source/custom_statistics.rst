Custom User-Defined Statistics
==============================

Starting from the ``StatRegistry`` feature, **OPA can be extended with arbitrary
new statistics without modifying the library source code**.

The extension point is a singleton registry (:class:`~one_pass.statistics.registry.StatRegistry`)
that maps stat-key strings to :class:`~one_pass.statistics.library.base.StatComputer`
subclasses.  Any key registered before a :class:`~one_pass.request.Request` is
constructed is a valid value for the ``stat`` request field.


Quick start
-----------

The three steps are:

1. **Subclass** :class:`~one_pass.statistics.library.base.StatComputer` and implement
   the four abstract methods.
2. **Register** the new class with the global :data:`~one_pass.statistics.registry.stat_registry`.
3. **Use** the new key in a :class:`~one_pass.request.Request` exactly like any
   built-in statistic.

.. code-block:: python

    import numpy as np
    from one_pass import Opa, stat_registry
    from one_pass.statistics.library import StatComputer, BaseCumulative

    class RmsComputer(StatComputer):
        """One-pass root mean square: RMS = sqrt(Σx² / N)."""

        stat_key = "rms"   # used as the Request stat value

        class Cumulative(BaseCumulative):
            def __init__(self, shape):
                self.sum_sq = np.zeros(shape, dtype=np.float64)
                self.count  = 0

        @classmethod
        def make_cumulative(cls, request, shape):
            return cls.Cumulative(shape)

        def update(self, cum, data_source, time, data_set_info, workers, logger):
            ax = data_source.get_axis_num("time")
            cum.sum_sq += np.sum(data_source.values ** 2, axis=ax, keepdims=True)
            cum.count  += data_source.time.size

        def finalize(self, cum, data_set_info, workers, logger):
            return np.sqrt(cum.sum_sq / cum.count)

        @classmethod
        def from_request(cls, request):
            return cls()

    # Register BEFORE creating any Request that uses stat="rms"
    stat_registry.register(RmsComputer)

    request = {
        "stat": "rms",
        "stat_freq": "daily",
        "time_step": 60,
        "variable": "pr",
        "save": False,
        "checkpoint": False,
    }
    opa = Opa(request)
    # Feed data chunks as usual …


The ``StatComputer`` interface
------------------------------

Every custom statistic must inherit from
:class:`~one_pass.statistics.library.base.StatComputer` and implement the
following abstract methods:

.. list-table::
   :header-rows: 1
   :widths: 35 10 55

   * - Method / attribute
     - Required
     - Description
   * - ``stat_key`` *(class attr)*
     - Recommended
     - Short string used as the ``stat`` value in ``Request``.
       Required when calling ``register()`` without an explicit key.
   * - ``make_cumulative(request, shape)``
     - **Yes**
     - Create and return an initialised cumulative-state object
       (subclass of :class:`~one_pass.statistics.library.base.BaseCumulative`).
   * - ``update(cum, data_source, time, data_set_info, workers, logger)``
     - **Yes**
     - Absorb one incoming data chunk into cumulative state (in-place).
       Return ``None`` for most statistics.
   * - ``finalize(cum, data_set_info, workers, logger)``
     - **Yes**
     - Convert cumulative state into the final ``np.ndarray``
       (or a ``(counts, edges)`` tuple for histogram-like statistics).
       Return ``None`` on non-root MPI ranks.
   * - ``from_request(request)``
     - **Yes**
     - Class-method constructor from a :class:`~one_pass.request.Request`.
   * - ``build_wireframe(wireframe, cum)``
     - No
     - Expand output dimensions (e.g. add a ``percentile`` or ``bin``
       axis).  The default implementation returns *wireframe* unchanged.


``BaseCumulative``
~~~~~~~~~~~~~~~~~~

Each :class:`~one_pass.statistics.library.base.StatComputer` subclass should
define a nested ``Cumulative`` class that inherits from
:class:`~one_pass.statistics.library.base.BaseCumulative` and declares typed
attributes for the state it needs to accumulate:

.. code-block:: python

    class MyComputer(StatComputer):

        class Cumulative(BaseCumulative):
            def __init__(self, shape):
                self.total = np.zeros(shape, dtype=np.float64)
                self.count = 0

``BaseCumulative`` provides a ``load()`` helper that Dask-loads any
:class:`xarray.DataArray` attributes in-place, which is called automatically
before serialisation to a checkpoint file.


The ``StatRegistry`` API
------------------------

The global singleton is accessible as:

.. code-block:: python

    from one_pass import stat_registry                      # recommended
    from one_pass.statistics.registry import StatRegistry   # direct import

.. rubric:: ``register(computer_cls, key=None, *, force=False)``

Register a :class:`~one_pass.statistics.library.base.StatComputer` subclass.

- If *key* is omitted, ``computer_cls.stat_key`` is used.
- Raises :class:`ValueError` if the key already exists and ``force=False``.
- Pass ``force=True`` to silently overwrite an existing entry.

.. code-block:: python

    stat_registry.register(MyComputer)                      # uses stat_key
    stat_registry.register(MyComputer, key="alias")         # explicit key
    stat_registry.register(MyComputer, key="alias", force=True)  # overwrite

.. rubric:: ``get(key)``

Return the registered class for *key*, or raise :class:`KeyError` with a
message listing all available keys.

.. code-block:: python

    cls = stat_registry.get("rms")

.. rubric:: Other helpers

``stat_registry`` also supports ``"rms" in stat_registry``, ``len(stat_registry)``,
iteration, ``.keys()``, and ``.items()``.


Extending a built-in computer
------------------------------

Custom computers may inherit from any existing
:class:`~one_pass.statistics.library.base.StatComputer` subclass to override
only the behaviour they need.  For example, the
``04_CapacityFactorHistogramComputer.ipynb`` notebook subclasses the built-in
:class:`~one_pass.statistics.library.histogram.HistogramComputer` and overrides
only ``update`` to transform wind-speed data into capacity-factor values before
delegating to the TDigest machinery:

.. code-block:: python

    from one_pass.statistics.library.histogram import HistogramComputer
    import xarray as xr
    import numpy as np

    class CapacityFactorHistogramComputer(HistogramComputer):
        stat_key = "capacity_factor_histogram"

        _WS    = np.array([1.5, 2.0, ..., 15.0])   # wind speed (m/s)
        _POWER = np.array([0, 2, ..., 2300])         # power (W)
        _MAX_POWER = 2300.0

        def update(self, cum, data_source, time, data_set_info, workers, logger):
            ws = np.asarray(data_source.values, dtype=np.float64)
            cf = np.interp(ws, self._WS, self._POWER) / self._MAX_POWER
            cf_da = xr.DataArray(cf, dims=data_source.dims,
                                 coords=data_source.coords, name=data_source.name)
            return super().update(cum, cf_da, time, data_set_info, workers, logger)

    stat_registry.register(CapacityFactorHistogramComputer)


Notebooks
---------

Two notebooks in the ``examples/`` directory demonstrate custom statistics:

- **03_CustomStatComputer.ipynb** — full walkthrough of implementing and running
  the ``RmsComputer`` shown above.
- **04_CapacityFactorHistogramComputer.ipynb** — domain-specific example extending
  ``HistogramComputer`` with a wind-power lookup table.

See :doc:`examples_tutorials` for the complete list of available notebooks.


Notes on MPI
------------

For the built-in statistics, MPI execution is restricted to ``"histogram"`` and
``"percentile"`` (which use TDigest-based cumulative state that can be merged
across ranks).  When ``stat`` is a custom plain-string key (i.e. not a
:class:`~one_pass.options.StatKey` member), this restriction is **not** enforced
by OPA.  Custom computers that claim MPI support are themselves responsible for
handling inter-rank communication in ``update`` and ``finalize``.
