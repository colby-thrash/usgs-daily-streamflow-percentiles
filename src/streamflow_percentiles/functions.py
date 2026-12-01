
import os
import sys
import glob
from datetime import timedelta
from dataretrieval import waterdata
import pandas as pd
from .helper_fxns import chunk_data

DATA_DIR = os.path.join('data', 'daily')
API_KEY_FILE = 'usgs_api_key.txt'


def activate_usgs_api_key():
    # register for key: https://api.waterdata.usgs.gov/signup/
    # A key passed on the command line (GitHub Action) wins over the local text file.
    if len(sys.argv) > 1:
        print('Found Command Line API Key Argument')
        api_key = sys.argv[1]
    elif os.path.isfile(API_KEY_FILE):
        with open(API_KEY_FILE) as f:
            api_key = f.readline()
    else:
        print("Code being run without a USGS API key")
        return

    os.environ["API_USGS_PAT"] = api_key
    print('USGS API key found successfully')


def get_usgs_gage_metadata(state_name='Missouri', pcode='00060'):
    '''
    With the switch from nwis to waterdata, this is now a two step process.
    The first call is to waterdata.get_time_series_metadata()
    The location ids from that call are used as input to waterdata.get_monitoring_locations() which has more metadata about the site

    Output:
        df with metadata about the site. data columns are defined by properties list
        Note that column names are different from the NWIS API
    '''

    # Query Water Data APIs for what monitoring locations were active within the last week
    active_time_series, _ = waterdata.get_time_series_metadata(
        state_name=state_name,
        parameter_code=pcode,
        statistic_id='00003', #daily mean
        end_utc='P1W',
        skip_geometry=True,
        )

    site_ids = active_time_series['monitoring_location_id'].unique().tolist()
    properties = [
        'monitoring_location_id',
        'agency_code',
        'monitoring_location_name',
        'county_name',
        'drainage_area',
        'site_type',
        'hydrologic_unit_code',
        'altitude',
        'vertical_datum',
        'original_horizontal_datum'
    ]

    chunks = []
    for chunk_ids in chunk_data(site_ids, 200):
        df, _ = waterdata.get_monitoring_locations(
            monitoring_location_id=chunk_ids,
            properties=properties,
        )
        chunks.append(df)

    return pd.concat(chunks)


def get_usgs_daily_api(site_id, start='1850-01-01', pcode='00060'):

    properties = [
        'time',
        'value',
        'approval_status',
        'qualifier',
        'monitoring_location_id',
        ]

    df, _ = waterdata.get_daily(
        monitoring_location_id=site_id,
        parameter_code=pcode,
        statistic_id='00003', # mean daily discharge
        time=f'{start}/..',
        skip_geometry=True,
        properties=properties,
       )
    df.set_index('time', inplace=True)

    return df


def load_local_data(fn):
    return pd.read_csv(fn, parse_dates=['time']).set_index('time')


def save_local_data(df, fn):
    # Write to a temp file, then swap it in, so a stopped run never leaves a partial CSV
    fn_tmp = fn + '.tmp'
    df.to_csv(fn_tmp)
    os.replace(fn_tmp, fn)


def update_local_data(fn_local, fn_today, site_id, yesterday):
    '''
    Update local data if gage data already exists by adding recent data to it.
        Loads local data as df
        If it already has yesterday's value, returns it without calling the USGS API
        Otherwise downloads from the first non-approved day (or the day after the last row
        if all data is approved) so cached provisional rows are replaced by current values
        If any data came back: replace local rows from that day on, write data to new fn, then delete old fn
        Return df
    '''

    df_local = load_local_data(fn_local)
    last_local_date = df_local.index[-1].replace(tzinfo=None)

    if str(last_local_date.date()) >= yesterday:
        print('Local Data Current')
        return df_local

    # Re-request from the first day that isn't approved, so approvals and revisions
    # replace cached provisional rows. If everything is approved, fetch only new days.
    not_approved = df_local.index[df_local['approval_status'] != 'Approved']
    if len(not_approved) > 0:
        start = not_approved[0]
    else:
        start = df_local.index[-1] + timedelta(days=1)

    print('Updating recent and provisional USGS API Data')
    df_new = get_usgs_daily_api(site_id, start=str(start.date()))     ## add end = yesterday to get rid of potential date mixup?

    if df_new.empty:
        # Nothing returned (not posted yet, or an API problem): keep the file as is
        return df_local

    df = pd.concat([df_local[df_local.index < start], df_new])
    save_local_data(df, fn_today)
    if fn_local != fn_today:
        # Delete the old file only after the new one is saved
        os.remove(fn_local)
    return df


def get_flow_data_time_series(site_ids, today, yesterday) -> dict[str, pd.DataFrame]:
    '''
    Load dict of dfs with updated daily data time series.
    The first run will download all data from USGS API and save locally.
    Subsequent runs load the local file and only call the USGS API
    if the file is missing data for yesterday.

    Input:
        site_ids: iterable of strings of gage site ids. Used in file name and as output dict keys.
        today: date as str 'YYYY-MM-DD', used to name updated files
        yesterday: date as str 'YYYY-MM-DD', the most recent day that should have data

    Output:
        Dict key: site number [str]
        Dict values: df time series of all daily data for the site
    '''

    os.makedirs(DATA_DIR, exist_ok=True)
    flow_data = {}

    for i, site_id in enumerate(site_ids, start=1):
        # The date in the file name is the date the file was last updated with new data.
        # Whether to call the USGS API is decided by the last date inside the file, not the name.
        fn_today = os.path.join(DATA_DIR, f'{site_id}_{today}.csv')
        existing_files = sorted(glob.glob(os.path.join(DATA_DIR, f'{site_id}_*.csv')))  # oldest to newest

        print(fn_today, f'- {i:03}/{len(site_ids)}', end=' - ')

        if existing_files:
            df = update_local_data(existing_files[-1], fn_today, site_id, yesterday)

        else:
            # First run for this gage: download the full record
            print('Downloading all data from USGS API')
            df = get_usgs_daily_api(site_id)
            if not df.empty:
                save_local_data(df, fn_today)

        if not df.empty:
            flow_data[site_id] = df

    return flow_data


def get_recent_values(flow_data, yesterday_str, col='value') -> pd.DataFrame:
    '''
    Get most recent time series value on or before yesterday and return as df.

    Input:
        flow_data: dict of n-day rolling averaged dfs with site_id str as keys
        yesterday_str = str of yesterdays data
        col = column of df to get recent values

    Output:
        df with single n-day averaged value for each gage without NaN recent
    '''

    last_rows = [df[:yesterday_str].iloc[-1] for df in flow_data.values() if not df.empty]

    recent_dvs = pd.DataFrame(last_rows).dropna(subset=col)
    recent_dvs.index.name = 'time'  # index name is lost when stacking rows (pd.Series) into a df

    return recent_dvs
