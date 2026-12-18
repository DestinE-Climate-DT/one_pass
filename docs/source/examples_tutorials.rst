Examples and Tutorials
==========================

Jupyter Notebooks
------------------

A collection of Jupyter notebooks is provided in the `examples <https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/tree/main/examples>`_ directory.
Shared helper utilities (synthetic data generation, etc.) live in ``examples/utils.py``.

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Notebook
     - Description
   * - `01_OnePassExample.ipynb <https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/blob/main/examples/01_OnePassExample.ipynb>`_
     - General OPA usage: mean, standard deviation, min/max, and sum over daily and monthly frequencies using synthetic precipitation data.
   * - `02_DistributionStats.ipynb <https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/blob/main/examples/02_DistributionStats.ipynb>`_
     - Histogram and percentile statistics with synthetic data; illustrates TDigest-based distribution estimation and output format.
   * - `03_CustomStatComputer.ipynb <https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/blob/main/examples/03_CustomStatComputer.ipynb>`_
     - Step-by-step guide to defining a custom ``RmsComputer`` (root mean square), registering it with ``stat_registry``, and running it through the standard ``Opa`` pipeline.
   * - `04_CapacityFactorHistogramComputer.ipynb <https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/blob/main/examples/04_CapacityFactorHistogramComputer.ipynb>`_
     - Domain-specific example: inheriting from the built-in ``HistogramComputer`` to build a capacity-factor histogram from a wind-speed-to-power lookup table.

Python script
---------------
A short ``wrapper.py`` script in the ``examples`` directory provides a minimal template for configuring and running the one_pass package from Python.
