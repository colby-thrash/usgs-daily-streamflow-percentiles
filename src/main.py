
import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from streamflow_percentiles.functions import (
    activate_usgs_api_key,
    get_usgs_gage_metadata,
    get_flow_data_time_series,
    get_recent_values
    )
from streamflow_percentiles.map_fxns import (
    create_gage_condition_map,
    prep_for_plotting,
    add_map_title
    )
from streamflow_percentiles.percentile_fxns import (
    get_rolling_avg_flow_data,
    get_percentiles,
    interpolate_percentile_of_recent_values,
    get_years_used_for_percentile_calcs
    )

MAP_DIR = os.path.join('content', 'html-maps')
N_DAY_WINDOWS = [1, 7, 14, 28]
# Use Missouri's date, not the runner's clock (GitHub runners use UTC, so a late-evening
# run would otherwise be stamped with tomorrow's date).
LOCAL_TZ = ZoneInfo('America/Chicago')

def main():
    today = datetime.now(LOCAL_TZ).date()
    yesterday = today - timedelta(days=1)
    today_str = today.isoformat()          # run date: names of updated cache files
    yesterday_str = yesterday.isoformat()  # data date: update check, recent values, percentiles, map titles
    print(today_str)

    activate_usgs_api_key()
    sites = get_usgs_gage_metadata()
    flow_data = get_flow_data_time_series(sites.monitoring_location_id, today_str, yesterday_str)

    for day in N_DAY_WINDOWS:
        print(f"Calculating {day}-day Percentiles")
        flow_data_nday = get_rolling_avg_flow_data(flow_data, day)
        recent_dvs = get_recent_values(flow_data_nday, yesterday_str)

        percentiles = get_percentiles(flow_data_nday, yesterday_str)
        percentile_year_count = get_years_used_for_percentile_calcs(percentiles)
        df = interpolate_percentile_of_recent_values(recent_dvs, percentiles)

        df_gage = prep_for_plotting(df, sites, percentile_year_count)
        m = create_gage_condition_map(df_gage, 'daily', 'value', 'NWD', 'Current Daily Mean')
        add_map_title(f'{day}-Day Streamflow Percentiles {yesterday_str}', m)
        m.save(os.path.join(MAP_DIR, f'streamflow-percentiles-{day:02d}day.html'))

if __name__ == "__main__":
    main()
