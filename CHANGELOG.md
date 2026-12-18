# Changelog

## [v0.11.0] - 2026/12/18

### Added
- **Mean Diurnal Cycle (`"mdc"`)** built-in statistic (`one_pass/statistics/library/mdc.py`): computes the mean value for each time-of-day bin across the full aggregation period.  The number of bins is derived from `request.time_step` as `N_bins = 1440 / time_step` (e.g. 24 bins for hourly data, 48 for half-hourly).  The output dataset carries a new `diurnal` dimension whose coordinate values are hours since midnight.  `StatKey.MDC` ("mdc") added to `options.py`; `MdcComputer` registered in `computers.py` and exported from `statistics/library/__init__.py`.
- **Custom user-defined statistics** via `StatRegistry` (`one_pass/statistics/registry.py`): a singleton registry maps stat-key strings to `StatComputer` subclasses.  Users can now extend OPA with arbitrary new statistics—without touching library source code—by subclassing `StatComputer`, defining a `stat_key` class attribute, and calling `stat_registry.register(MyComputer)` before creating a `Request`.  The `make_stat_computer` factory and the full `Opa` pipeline automatically discover registered entries.  The registry is exported as `one_pass.stat_registry` in the top-level package.  See `examples/03_CustomStatComputer.ipynb` for a minimal RMS example and `examples/04_CapacityFactorHistogramComputer.ipynb` for a domain-specific extension of the built-in `HistogramComputer`.
- `Request.stat` now accepts plain `str` values in addition to `StatKey` members, enabling registered custom keys to pass validation; MPI restriction is also relaxed for non-`StatKey` entries so custom computers may supply their own parallelism strategy.
- Notebooks reorganised under `examples/`: `01_OnePassExample.ipynb` (general usage), `02_DistributionStats.ipynb` (histogram & percentile), `03_CustomStatComputer.ipynb` (custom `RmsComputer`), `04_CapacityFactorHistogramComputer.ipynb` (capacity-factor histogram); shared helpers extracted to `examples/utils.py`.
- Optional spatial **mask** for TDigest-based statistics (`histogram`, `percentile`): request key `mask` (path to `.npy` or `.nc`), loaders on `DatasetInfo.from_mask`, masked-out grid points excluded from cumulative updates, full-grid output with `NaN` (percentile) or `0` / `NaN` (histogram counts / bin edges), and a `mask` variable in the final `xr.Dataset`; serial, multiprocessing, and MPI paths supported (`tests/test_mask.py`)
- `OpaComputeEngine` (`one_pass/engine.py`) consolidates the entire compute pipeline; `Opa` is reduced to a thin facade with delegation properties and direct-delegate methods
- `StatComputer` ABC (`statistics/library/base.py`) and ten concrete subclasses (`statistics/computers.py`) replace the `_UPDATE_FUN`, `_FINALIZE_FUNCTIONS`, and `_SHAPE_CONVERSION` dispatch tables with polymorphism; per-computer typed `Cumulative(BaseCumulative)` classes replace the untyped `CumulativeStats(defaultdict)`
- `OpaComputeContext` protocol (`one_pass/_protocols.py`) and `DatasetInfo` dataclass (`one_pass/datasetinfo.py`) extracted to break circular imports and remove `TYPE_CHECKING` guards across the codebase
- Engine-isolation test suite `tests/test_engine.py`
- Bias-adjustment request keys aligned with `bias_corr` v0.5.8: `ba_detrend_method`, `ba_detrend_start_year`, `ba_detrend_slope_file`, `ba_correct_dry_days`, `ba_future_dry_day_weight`, `ba_dry_day_criteria`, `ba_min_wet_fraction`, `ba_max_dry_day_factor`, `ba_max_output`, `ba_cluster`
- Tests `tests/test_bias_adjustment_request.py` for validation and adapter forwarding to `bias_corr`

### Changed
- Bias adjustment interface aligned with `bias_corr` v0.5.8 (`ba_cluster` forces evaluate-only mapping; new kwargs forwarded in `one_pass/statistics/bias_correction.py`)
- Bias Adjustment dependency (`bias_corr`) updated to v0.5.8
- `OpaTime` and `OpaStatistics` constructors take explicit dependencies instead of the `Opa` god object; all major helper functions (`save_output_nc`, `remove_checkpoints`, `check_raw`, …) similarly take explicit arguments instead of `opa: Opa`
- `OpaStatistics.initialize()` returns `StatisticsInitResult` instead of mutating caller state; `add_final()` takes explicit `(cur_statistics, num_statistics)` and returns `bool`
- `DatasetInfo` fields renamed: `shape_data_source_tail` → `spacial_shape`, `size_data_source_tail` → `spacial_size`
- `StatComputer.update` drops the `weight` argument (derivable from `data_source.time.size`)

### Removed
- `statistics/cumulative.py` and `statistics/tdigest.py`, superseded by the `StatComputer`/`BaseCumulative` hierarchy

### Fixed
- Fix output data variable name `None` when `compute()` is passed an unnamed `xr.DataArray`.
- Clear validation errors for invalid `ba_agg_method` / `ba_future_method` when bias adjusting
- `scripts/run_mpi_tests.sh`: run MPI checks through `scripts/test_mpi_functionality.py` instead of launching pytest under `mpirun`, consistent with `pyproject.toml` ignoring `tests/mpi` and disabling MPI pytest plugins in the default test run.

## v0.10.0 - 2026/02/23

### Added
- Multiprocessing (MP) using `Opa(..., workers=n_workers)` utilizes `/dev/shm` strategy to overcome `TDigest` serialization bottleneck in MP environments

### Updated
- Centralization of serial, MP and MPI checkpoint file names for improved consistency

### Fixed
- Logging level gets properly propagated in `Opa` constructor
- For "percentile" stats, fix output dataset dimensions so they are `("time", "percentile" (string), "height", "lat", "lon")`

## v0.9.2 - 2026/01/23

### Fixed
- Fixed IAMS statistic

## v0.9.1 - 2025/10/28

### Added
- OPA properties `Opa.result` and `Opa.finalized`
- Checkpoint to custom location

### Updated
- Improved logging
- Merge CI linting jobs in a single one

### Fixed
- Stop accumulation in instance after output
- Test data collection in CI pipeline
- Disable pytest plugins to prevent MPI errors in CI pipeline

## v0.9.0 - 2025/10/17

### Added
- Data fetch helper script `tools/get_test_data.sh` to download `data/pr_12_months.nc`
- Time normalization tests in `tests/test_time_normalization.py` (public helpers `convert_word_to_minutes`, `get_minutes_into_word`)
- New time APIs and utilities under `one_pass/time/`: `timestamps.py` and `opa_time.py`
- New parameter `as_float32` in `Opa` class initialization to control float32 conversion (defaults to `False`)
- Multiprocessing Support: Single-node parallelization via `workers` parameter in `Opa` constructor
- MPI Support: Distributed parallel computing for `histogram` and `percentile` statistics via Message Passing Interface
- MPI Test Infrastructure and Utilities: Test suite in `tests/mpi/`
- OPA metadata attributes in output datasets: `OPA_version`, `OPA_timestep`, `OPA_last_timestamp`, and `OPA_num_timestamps`

### Updated
- Improved type annotations and formatting across `one_pass/opa.py`
- Tests refactored to use fixtures and helpers reducing duplication
- Adopted enums `StatKey` and `FrequencyKey` across logic and tests
- Rewrote `one_pass/convert_time.py`
- Major update in tests
- Split `one_pass/opa.py` into smaller modules (e.g. `one_pass/request.py`)
- Moved from `setup.py` to `pyproject.toml`

### Fixed
- More robust request validation and error messages; consistent handling for `raw`, histogram, percentile, and frequency checks
- Raise a clear error when `checkpoint_filepath` is missing before loading checkpoints
- Formatting in tests
- Accurate minute conversions for `monthly`, `3monthly`, `yearly`, and `10yearly`
- Correct minutes-into-period calculation for `daily_noon`, weekly starts, and 10-year windows (with `first_year`)
- More robust validation and defaults for `thresh_exceed` and `percentile_list`

### Removed
- Feature: Zarr functionality, i.e. compress pickle if larger than a certain size. See issue [\#71](https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/issues/71)
- Feature: Time rollback, i.e. remove statistics if incoming timesteps are before intermediate points. See issue [\#72](https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/issues/72)
- Legacy `tests/test_bias_correction.py`
- Removed logic for deprecated `bias_adjustment` key and statistic
- Removed class `Fixed`

## v0.8.2 - 2025/10/06

### Added
- Feature to control compression using Zarr, `use_zarr` (defaults to `False`)

### Updated
- Bias Adjustment dependency updated to v0.5.5

## v0.8.1 - 2025/09/18

### Added
- Install bias adjustment as extra with `pip install '.[ba]'`
- CI `id_token` for each gitlab CI job

### Updated
- Bias Adjustment dependency updated to v0.5.4: new request keys
- Re-enabled LUMI testing
- Updated minimum required Python version from 3.9 to 3.10

## v0.8.0 - 2025/05/16

### Added
- New request key `compression`.

## v0.7.4 - 2025/05/15

### Fixed
- Fix type of histogram edges dataset

## v0.7.3 - 2025/05/14

### Updated
- Update crick dependency: v0.0.8

### Fixed
- Type checking of request `percentile_list` and `thresh_exceed`
- Fix bug in percentile dataset creation

## v0.7.2 - 2025/03/24

### Updated
- Updated documentation with bias adjustment procedure
- Formatted Notebook examples and updated data source
- Updated contact information
- Updated linked version of bias adjustment in the README.

## v0.7.1 - 2025/01/31

### Added
- Feature to prevent OPA checkpoints removal, via the argument `keep_checkpoints` in the `Opa` constructor.

### Updated
- For bias adjustment, implemented reading the mask file, which is assumed placed in the bias adjustment reference files, with the name `mask.npy`

### Fixed
- Resolved deferred computation of the Dask Array, by calling data.load()

## v0.7.0 - 2024/12/02

### Added
- Bias Correction / One Pass interaction via optional dependency.
- New keys in OPA request to ask for bias corrected statistics, set via `bias_adjust=True`.

## v0.6.4 - 2024/12/02

### Changed
- Build **crick** package via Github tag (see [Crick issue](https://github.com/dask/crick/issues/42))

### Fixed
- Maintenance of package version via `setuptool_scm`
- `pyproject.toml` for build package
- Few linting changes
- Fix CI/CD pipeline, add python 3.11 and 3.12

## v0.6.3 - 2024/10/25

### Added
- Changelog added

### Fixed
- Temporary fix in request key "bias adjustment" validation

## v0.6.2 - 2024/04/29

### Fixed
- Error fixed with 'time.time_stamp' in `check_time.py`

## v0.6.1 - 2024/03/19

### Changed
- File names for statistics now include the timestep of the data, not for raw data, see docs
- All new coordinates created by the one pass (percentiles, durations (iams), thresholds) will have associated attributes
- Thresholds are now passed as a list meaning the OPA can handle multiple thresholds. These will added as a new dimension with corresponding co-ordinate
- New lines added to the config file for the way users can request bias adjustment

### Fixed
- Bug in v0.6.0 meant that min and max and lost the variable for timings, this has been returned

## v0.6.0 - 2024/02/28
**Note:** the original v0.6.0 tag was deleted

### Changed
- If you want to call the bias correction then the function call is now `dm = opa_obj.compute_bias_correction(data)`
- The request for yearly statistics should now use the word `"yearly"` not `"annually"`. All calls with `"annually"` will still work but will give a warning that this value will be deprecated in the future.
- The OPA will now check the given `time_step` in the request if more than one piece of data has been passed. This will change the time step to the real time step and give a warning. This has been causing some errors in the workflow with incorrect time steps in the request.
- Checkpoint filenames will contain the all the details of the request, including the timestamp.
- Mix up of names between mean and sum for the final file
- The OPA now includes a debug logger to give more information on what is happening in case of failure. As with the gsv, to call the debugger `opa_obj = opa(config, logging_level='debug')`. This is outlined in the documentation
- Metadata will now append the `history` attribute, it will not add a new `history_opa` attribute

### Fixed
-  Fixed error in the `setup.py` and the installation not working properly. This tag has fixed this bug along with bug fixes for the bias_correction
- Bug fix for raw data. Previously in the request for raw data there was bug and you needed to include the keys in the request `stat_freq` and `output_freq`. These are not required anymore in the request for raw data and if they are  given they will be ignored. The OPA will not append raw data, it will simply save the data it is passed
- Further bug spotted with update of the monthly digest files not finding the correct file so were re-initiating the digests every time, this has now been fixed
- Erroneous print  which had not been removed

## v0.5.3 - 2024/01/10
- See merge request `digital-twins/de_340/one_pass!34`

## v0.5.2 - 2023/12/15

### Changed
- User warnings included about how raw data will not be aggregated, it will simply be saved with the time dimension that it is passed. stat_freq and output_freq are not required for a raw data request.
- User warnings included about the appropriate combinations between stat_freq and output_freq, don't want to allow an output_freq much larger than stat_freq.

### Fixed
- Fixed numpy less than 1.26 to satisfy crick dependencies

## v0.5.1 - 2023/11/30

### Changed
- OPA class no longer carrying through unnecessary attributes such as `'ds_tail'` - help with size and speed
- When reading from gsv some arrays were being loaded as dask, causing dask instructions to be written as checkpoints (and creating very large checkpoints), these are now loaded into memory before checkpointing so checkpoint is correct size

### Fixed
- Fixed bug that will avoid writing checkpoint for recursive calls if the final statistic is present
- Fixed attributes bug

## v0.5.0 - 2023/10/09

### Changed
- In data request, `out_filepath` has become `save_filepath`
- Removed unnecessary key value pairs from data request (e.g. percentile list, thresh_exceed) unless required for the statistic
- If `output_freq` not given in request will default to `save_freq`
- Histograms formally implemented
- New frequencies `2hourly` and `10annually` implemented
- For bias correction, `"save":false`, will always digest objects
- Checkpointing for digest objects now uses zarr if over pickle limit
- Environment has changed package for t-digest
- Percentiles no longer includes 0 percentile (which has no meaning)
- For full range of percentiles the request is now `"percentile_list" : []`
- If `"stat_freq":"continuous"`, and 'old' data is passed, if that data falls within the range of `output_freq` it will skip over the data and wait for the next piece, otherwise it will re-initialise the continuous statistic

## v0.4.2 - 2023/09/14

### Changed
- Includes IAMS statistic
- Changes to output for bias correction

### Fixed
- Bug fix for daily noon

## v0.4.1 - 2023/08/30

### Changed
- Added freq 'daily_noon' which runs for 24 hrs but starting at 13:00

## v0.4 - 2023/08/29
- Tag for deliverable **D340.9.1.1** that will be copied to the CSC github

## v0.1_bc - 2023/07/13
- Stable version

## v0.3.5 - 2023/07/06

### Fixed
- Fixed checkpointing bug when running continuous stat

## v0.3.4 - 2023/07/06

### Fixed
- Fixed rounding bug for continuous option

## v0.3.3 - 2023/07/05

### Changed
- Naming of variables back to just variable name e.g `'u10'`, not `'u10_mean'`

## v0.3.2 - 2023/07/05
- Stable release for AQUA deliverable

## v0.3.1 - 2023/06/30

### Changed
- This now has the option of the none statistic as well the option of `'all'` for a full range of percentiles

## v0.3.0 - 2023/06/21

### Changed
- This version now includes options for percentile calculation. Although not parallelised so computation may be slow.

## v0.2.3 - 2023/06/16

### Changed
- Now will checkpoint will ZAR files larger than 2 GB

## v0.2.2 - 2023/05/23

### Changed
- More robust at dealing with different time steps

## v0.2.1 - 2023/05/11

### Fixed
- Fixed bugs relating to the recursive call of the algorithm, dynamic checkpointing files and more robust file name creation

## v0.2.0 - 2023/04/24

### Added
- Full restartability with checkpointing
- Supports any data shape (doesn't need to be lat/lon)
- Option of continuous statistic (with monthly files)
- Functionality and accuracy tests included in test folder

## v0.1.1 - 2023/04/11

### Fixed
- Updated version with issue [\#7](https://earth.bsc.es/gitlab/digital-twins/de_340-2/one_pass/-/issues/7) fixed, previously code was throwing error if the timestamps of the data were not wholly divisible by the requested statistic. E.g. hourly data with time stamps at every 17 minutes past the hour would throw an error as a 'daily' statistic would not be a complete day. Now code will run but flag a warning

## v0.1.0 - 2023/03/30
- First release
