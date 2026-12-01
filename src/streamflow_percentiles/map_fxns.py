## Copied from tutorial:
# https://doi-usgs.github.io/hyswap/examples/site_conditions_examples.html

import os
import folium
import geopandas as gpd
import pandas as pd
import hyswap

COUNTY_SHAPEFILE = os.path.join('data', 'gis', 'MO_2014_County_Boundaries_shp')
COUNTY_LINE_STYLE = {'weight': 1.5, 'color': 'black', 'opacity': 0.25}
MIN_RECORD_YEARS = 30   # gages with shorter records are shown as "Not Ranked"
DATE_FORMATS = {'instantaneous': '%Y-%m-%d %H:%M', 'daily': '%Y-%m-%d'}
OTHER_COLOR = '#e3e0ca'       # light taupe, non-drought flows on drought maps
NOT_RANKED_COLOR = '#bbbbbb'  # grey


def prep_for_plotting(df, sites, percentile_year_count):
    # categorize streamflow by the estimated streamflow percentiles
    df = hyswap.utils.categorize_flows(df, 'est_pct', schema_name="NWD")

    # Prep Data for mapping by joining site information and flow data
    gage_df = pd.merge(sites, df.reset_index(), how="right", on="monitoring_location_id")

    # Add year count to gage_df
    gage_df['record_length_yr'] = gage_df['monitoring_location_id'].map(percentile_year_count)

    # Add link to site page
    gage_df['Sitepage Link'] = (r'<a href=https://waterdata.usgs.gov/monitoring-location/' +
                                gage_df.monitoring_location_id + ' target="_blank">' + gage_df.monitoring_location_id + '</a>')

    return gage_df


def load_counties_shapefile():
    return gpd.read_file(COUNTY_SHAPEFILE).to_crs(4326)


def add_counties_to_map(m):
    counties = load_counties_shapefile()

    # county lines, then the state outline
    for outline in [counties.boundary, counties.dissolve().boundary]:
        folium.GeoJson(outline.to_json(), style_function=lambda _: COUNTY_LINE_STYLE).add_to(m)


def add_map_title(title, m):
    title_html = f'<h3 align="center" style="font-size:24px"><b>{title}</b></h3>'
    m.get_root().html.add_child(folium.Element(title_html))


def build_colormap(schema):
    '''Schema colors with the optional low and high end colors added.'''
    colors = schema['colors']
    if 'low_color' in schema:
        colors = [schema['low_color']] + colors
    if 'high_color' in schema:
        colors = colors + [schema['high_color']]
    return colors


def create_gage_condition_map(gage_df, flow_data_type, flow_data_col, map_schema, streamflow_data_type):
    """
    Function to create a `gpd.explore()` map of site conditions.

    Parameters
    ----------
    gage_df : geopandas.GeoDataFrame
        A dataframe containing streamflow values and percentiles for all sites to be
        displayed in the map. Dataframe must contain the columns 'time', 'est_pct',
        'monitoring_location_id', and 'monitoring_location_name'
    flow_data_type : string
        One of "instantaneous" or "daily", describing the type of data in `gage_df`
    flow_data_col : string
        The name of the column containing the mapped flow data
    map_schema : string
        One of 'NWD', 'WaterWatch', 'WaterWatch_Drought', 'WaterWatch_Flood', 'WaterWatch_BrownBlue', and 'NIDIS_Drought'.
    streamflow_data_type : string
        A title to be added to the legend to describe the data displayed

    Returns
    -------
    folium.Map
        The map of gage conditions
    """
    # Format date and set to str type for use in map tooltips
    gage_df['Date'] = gage_df['time'].dt.strftime(DATE_FORMATS[flow_data_type])
    gage_df = gage_df.drop(columns='time')

    # create colormap for map from hyswap schema
    flow_cond_cmap = build_colormap(hyswap.utils.retrieve_schema(map_schema))

    # if creating a drought map, set handling of non-drought flows
    if map_schema in ['WaterWatch_Drought', 'NIDIS_Drought']:
        gage_df['flow_cat'] = gage_df['flow_cat'].cat.add_categories('Other')
        gage_df.loc[gage_df['flow_cat'].isnull(), 'flow_cat'] = 'Other'
        flow_cond_cmap = flow_cond_cmap + [OTHER_COLOR]

    # gages with short records go in a "Not Ranked" category
    gage_df['flow_cat'] = gage_df['flow_cat'].cat.add_categories('Not Ranked')
    gage_df.loc[gage_df.record_length_yr < MIN_RECORD_YEARS, 'flow_cat'] = 'Not Ranked'
    flow_cond_cmap = flow_cond_cmap + [NOT_RANKED_COLOR]

    # renaming columns with user friendly names for map
    gage_df = gage_df.rename(columns={flow_data_col: 'Discharge (cfs)',
                                      'est_pct': 'Estimated Percentile (%)',
                                      'monitoring_location_id': 'USGS Gage ID',
                                      'monitoring_location_name': 'Streamgage Name',
                                      'flow_cat': 'Streamflow Category',
                                      'record_length_yr': 'Recond Length (yr)'
                                      })
    # Create map
    m = folium.Map(
        location=(38.36768, -91.75),
        zoom_start=7,
        tiles="https://basemap.nationalmap.gov/arcgis/rest/services/USGSHydroCached/MapServer/tile/{z}/{y}/{x}",
        attr="USGS The National Map",
    )

    add_counties_to_map(m)

    gage_df.set_crs(crs="EPSG:4326").to_crs("EPSG:5070").explore(
        m=m,
        column="Streamflow Category",
        cmap=flow_cond_cmap,
        tooltip=["USGS Gage ID",
                 "Streamgage Name",
                 "Streamflow Category",
                 "Discharge (cfs)",
                 "Estimated Percentile (%)",
                 "Date",
                 "Recond Length (yr)"],
        popup=['Sitepage Link'],
        tiles="CartoDB Positron",
        marker_kwds=dict(radius=5),
        legend_kwds=dict(caption=streamflow_data_type + '<br> Streamflow  Category'))
    return m
