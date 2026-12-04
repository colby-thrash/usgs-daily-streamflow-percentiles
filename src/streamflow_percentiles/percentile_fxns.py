import numpy as np
import hyswap
import pandas as pd
from .helper_fxns import qaqc_usgs_data


# Percentile levels (thresholds) used for calculations.
# Intervals of 5 or less are recommended to have sufficient levels to interpolate between in later calculations.
# 0 and 100 are left out on purpose; refer to the min and max values returned instead.
PERCENTILE_LEVELS = np.array([1, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50,
                              55, 60, 65, 70, 75, 80, 85, 90, 95, 99])


def get_rolling_avg_flow_data(flow_data: dict[str, pd.DataFrame], day: int, col: str='value') -> dict[str, pd.DataFrame]:
    '''
    Input:
        Dict of dfs with time sries of daily streamflow data
        dfs are output from fxn get_flow_data_time_series() using the USGS daily data API

    Output:
        Dict of dfs of the same shape as the input with 'day'-day rolling averages applied
    '''

    flow_data_nday = {}
    for site_id, df in flow_data.items():
        df = qaqc_usgs_data(df, col)
        if not df.empty:
            flow_data_nday[site_id] = hyswap.utils.rolling_average(df, col, f'{day}D').round(2)
    return flow_data_nday


def calculate_single_day_percentile_thresholds(df, month_day, col='value') -> pd.DataFrame:
    '''
    Calculate data values for percentiles defined by PERCENTILE_LEVELS
    Tutorial did calculations for every day of the year, this code only calculates for the single date of interest

    Input:
        df: time series of all data for single gage
        month_day: 'MM-DD' string for the day of year of interest
        col: column of df for percentile calculation

    Output:
        df of percentiles with date (mm-dd) as index and percentile_level as columns
    '''

    # drop_na: NaN n-day averages (gaps, -999999) are not counted as years of record
    s_doy = hyswap.filter_data_by_month_day(df, month_day, col, drop_na=True)
    return hyswap.calculate_fixed_percentile_thresholds(s_doy, percentiles=PERCENTILE_LEVELS)


def get_percentiles(flow_data, yesterday_str, col='value', filt_col='approval_status') -> dict[str, pd.DataFrame]:
    '''
    Calculate percentiles of n-day rolling averaged time series data.

    Input:
        flow_data = dict of dfs with time series of n-day rolling averaged
        yesterday_str: date string 'YYYY-MM-DD' for day of calculation
        col = column of df to do percentile calculations
        filt_col = column of df to use as filter for approved data

    Output: Dict
        key: site_id
        value: pd.DataFrame of percentiles for date `yesterday_str`
    '''

    month_day = yesterday_str[5:]  # 'YYYY-MM-DD' -> 'MM-DD'
    percentile_thresholds = {}

    for site_id, df in flow_data.items():

        if df.empty:
            print(f'{site_id} does not have daily data')
            continue

        if col not in df.columns:
            print(f'No standard discharge data column found for site {site_id}, skipping')
            continue

        # Only approved data should be used to calculate statistics
        approved = hyswap.utils.filter_approved_data(df, filt_col)
        percentile_thresholds[site_id] = calculate_single_day_percentile_thresholds(approved, month_day, col)

    return percentile_thresholds


def interpolate_percentile_of_recent_values(
        recent_dvs: pd.DataFrame,
        percentile_values,
        col='value',
        grp_col='monitoring_location_id'
    ) -> pd.DataFrame:

    '''
    Uses percentile values calculated from the entire dataset to interpolate the estimated percentile value for a new value

    Input:
        recent_dvs: df with single value for each
        percentile_values:
        col = column of df to do percentile calculations

    Output:
        returns recent_dvs with null data removed and the addition of column 'est_pct'
    '''

    pieces = []

    for site_id, site_df in recent_dvs.groupby(grp_col):
        thresholds = percentile_values.get(site_id)

        # Skip sites with no percentiles, all-null percentiles, or no recent value
        if thresholds is None or thresholds.isnull().all().all():
            continue
        if site_df[col].isna().values[-1]:
            continue

        est_pct = hyswap.percentiles.calculate_fixed_percentile_from_value(site_df[col], thresholds)
        pieces.append(site_df.assign(est_pct=est_pct))

    return pd.concat(pieces) if pieces else pd.DataFrame()


def get_years_used_for_percentile_calcs(percentile_values) -> dict[str, int]:
    '''
    Determine how many years of data were used for percentile calculation

    Input:
        percentile_values: dict of dfs with percentile data. df is from hyswap.calculate_single_day_percentile_thresholds() called in get_percentiles()

    Output: Dict
        key: site_id
        value: int of years used in percentile calculating
    '''

    return {site_id: p['count'].values[0] for site_id, p in percentile_values.items()}
