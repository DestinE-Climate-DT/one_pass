Spatial masking (histogram and percentile)
=============================================

Overview
--------

For **histogram** and **percentile** statistics only, OPA supports an optional boolean **spatial mask**. Grid points where the mask is ``True`` are included in the T-Digest updates; points where the mask is ``False`` are skipped during accumulation and receive sentinel values in the finalized output.

This is useful when statistics should be computed only over land, a basin, or any irregular subdomain while still returning arrays on the **full** model grid.

Quick start
-----------

Add ``mask`` to your request (YAML or Python dictionary):

.. code-block:: yaml

   stat: percentile
   stat_freq: daily
   time_step: 60
   variable: pr
   percentile_list: [0.5, 0.9]
   mask: /path/to/land_mask.npy
   save: true
   save_filepath: /path/to/output/

.. code-block:: python

   request = {
       "stat": "histogram",
       "stat_freq": "monthly",
       "time_step": 60,
       "variable": "tas",
       "bins": 20,
       "mask": "/path/to/mask.nc",
       "save": True,
       "save_filepath": "/path/to/output/",
   }
   opa = Opa(request)
   result = opa.compute(data)

Mask file formats
-----------------

================== ========================================================================
 Format             Requirements
================== ========================================================================
 ``.npy``           2D array, shape ``(lat, lon)``. Boolean or 0/1. Coordinates are taken
                    from the incoming data on the first ``compute`` call.
 ``.nc``            NetCDF with a variable named ``mask`` and dimensions ``lat``, ``lon``.
                    ``lat`` and ``lon`` coordinate **values** must match the input data.
================== ========================================================================

Values are cast to boolean: ``True`` means *include* the grid point; ``False`` means *exclude* it.

Validation
----------

When the ``Opa`` request is built, OPA checks that:

* ``mask`` is a ``str`` or ``Path`` pointing to an existing, non-empty file.
* The extension is ``.npy`` or ``.nc``.
* ``stat`` is ``histogram`` or ``percentile`` (masking is not supported for other statistics).

At initialization, the spatial shape of the mask is compared to the incoming data. Extra **singleton** spatial dimensions in the data (for example ``height`` of size 1) are allowed; OPA logs a warning and broadcasts the mask.

Effect on output
----------------

Output arrays keep the same spatial dimensions as the input. Masked-out locations are filled as follows:

================== ==========================================
 Statistic          Masked-out cells
================== ==========================================
 ``percentile``     ``NaN`` for all percentiles
 ``histogram``      ``0`` for bin counts; ``NaN`` for bin edges
================== ==========================================

When masking is enabled, the output ``xr.Dataset`` also contains a **`mask`** variable documenting which cells were included. See :doc:`a_note_on_the_output`.

Parallel execution
------------------

Masking works with serial computation, :doc:`multiprocessing <parallel_computing_quick_reference>` (``workers > 1``), and MPI launches for histogram/percentile. T-Digest state is allocated only for unmasked points, which reduces memory and work when the mask is sparse.

Further reading
---------------

Implementation notes and an acceptance checklist for issue tracking are in ``MASKING_FEATURE.md`` at the repository root.
