import numpy as np
import pandas as pd
import xarray as xr


def create_seeded_test_data(
    time_steps=48,
    lat_size=12,
    lon_size=10,
    seed=12345,
    start_date="2021-01-01",
):
    """Create deterministic test data with a fixed random seed.

    Args:
        time_steps: Number of time steps (default: 48)
        lat_size: Number of latitude points (default: 12)
        lon_size: Number of longitude points (default: 10)
        seed: Random seed for reproducibility (default: 12345)
        start_date: Start date for the time coordinate (default: "2021-01-01")

    Returns:
        xarray.Dataset with synthetic precipitation-like data
    """
    np.random.seed(seed)

    # Create realistic precipitation-like data using exponential distribution
    # This mimics actual precipitation patterns better than normal distribution
    data = np.random.exponential(scale=2.0, size=(time_steps, lat_size, lon_size))

    # Add spatial patterns (gradient from south to north)
    for i in range(lat_size):
        data[:, i, :] *= 1.0 + 0.3 * (i / lat_size)

    # Add temporal variation (diurnal cycle)
    for t in range(time_steps):
        cycle_factor = 1.0 + 0.2 * np.sin(2 * np.pi * t / 24)
        data[t, :, :] *= cycle_factor

    # Add some zeros (dry periods) and extreme values for edge case testing
    data[data < 0.05] = 0.0
    extreme_mask = np.random.random(data.shape) < 0.05
    data[extreme_mask] *= 5.0

    # Create coordinate arrays
    time_coords = pd.date_range(start_date, periods=time_steps, freq="h")
    lat_coords = np.linspace(-30, 30, lat_size)
    lon_coords = np.linspace(-50, 50, lon_size)

    dataset = xr.Dataset(
        {
            "pr": xr.DataArray(
                data,
                dims=["time", "lat", "lon"],
                coords={
                    "time": time_coords,
                    "lat": lat_coords,
                    "lon": lon_coords,
                },
            )
        }
    )

    return dataset
