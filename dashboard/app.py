
import os
import json

import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

from src.analytics.dashboard_data import (
    create_dashboard_spark,
    load_dashboard_data,
    get_filter_options,
    filter_taxi_data
)

from src.analytics.metrics import calculate_kpis
from src.analytics.demand import (
    hourly_trip_demand,
    weekly_trip_demand
)
from src.analytics.locations import (
    top_pickup_locations,
    top_dropoff_locations
)
from src.analytics.revenue import (
    daily_revenue,
    payment_analysis,
    distance_fare_analysis
)
from src.analytics.trip_patterns import (
    trip_duration_analysis,
    duration_category_analysis
)


# ==================================================
# 1. PAGE CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="NYC Taxi Intelligence",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==================================================
# 2. DASHBOARD THEME
# ==================================================

st.markdown("""
<style>

.stApp {
    background-color: #0B1120;
    color: #F8FAFC;
}

.block-container {
    padding-top: 2rem;
    padding-bottom: 2rem;
}

[data-testid="stSidebar"] {
    background-color: #111C2E;
    border-right: 1px solid #26364F;
}

[data-testid="stSidebar"] * {
    color: #F8FAFC;
}

h1, h2, h3, h4 {
    color: #F8FAFC !important;
    font-weight: 700 !important;
}

p, label {
    color: #E2E8F0;
}

[data-testid="stMetric"] {
    background-color: #172337;
    border: 1px solid #2D405B;
    padding: 18px;
    border-radius: 12px;
    transition: all 0.2s ease;
}

[data-testid="stMetric"]:hover {
    border-color: #22D3EE;
    background-color: #1D3049;
    transform: translateY(-3px);
}

[data-testid="stMetricLabel"] {
    color: #CBD5E1 !important;
}

[data-testid="stMetricValue"] {
    color: #FFFFFF !important;
    font-weight: 700 !important;
}

.stButton > button,
.stFormSubmitButton > button {
    background-color: #0891B2;
    color: #FFFFFF !important;
    border: 1px solid #22D3EE;
    border-radius: 9px;
    padding: 8px 18px;
    font-weight: 600;
    transition: all 0.2s ease;
}

.stButton > button:hover,
.stFormSubmitButton > button:hover {
    background-color: #22D3EE;
    color: #082F49 !important;
}

[data-testid="stPlotlyChart"] {
    background-color: #111C2E;
    border: 1px solid #26364F;
    border-radius: 14px;
    padding: 10px;
}

[data-testid="stDataFrame"] {
    border: 1px solid #26364F;
    border-radius: 10px;
}

hr {
    border-color: #334155;
}

</style>
""", unsafe_allow_html=True)


# ==================================================
# 3. COLOR CONFIGURATION
# ==================================================

COLORS = {
    "panel": "#111C2E",
    "cyan": "#22D3EE",
    "blue": "#38BDF8",
    "green": "#34D399",
    "purple": "#A78BFA",
    "orange": "#FBBF24",
    "red": "#F87171",
    "text": "#F8FAFC",
    "grid": "#334155"
}

REPORT_FOLDER = "data/reports"


# ==================================================
# 4. CACHED SPARK RESOURCES
# ==================================================

@st.cache_resource
def get_spark():
    return create_dashboard_spark()


@st.cache_resource
def get_source_data():
    spark = get_spark()
    return load_dashboard_data(spark)


@st.cache_resource
def get_options():

    taxi_df, zone_df = get_source_data()

    return get_filter_options(
        taxi_df,
        zone_df
    )


# ==================================================
# 5. LOAD DATA QUALITY REPORT
# ==================================================

@st.cache_data
def load_json_report(filename):

    path = os.path.join(
        REPORT_FOLDER,
        filename
    )

    with open(path, "r") as file:
        return json.load(file)


# ==================================================
# 6. FILTERED ANALYTICS
# ==================================================

@st.cache_data(show_spinner="Processing taxi data...")
def calculate_analytics(
    start_date,
    end_date,
    pickup_borough,
    dropoff_borough,
    pickup_zone,
    dropoff_zone,
    payment
):

    taxi_df, zone_df = get_source_data()

    filtered_df = filter_taxi_data(
        taxi_df,
        zone_df,
        start_date,
        end_date,
        pickup_borough,
        dropoff_borough,
        pickup_zone,
        dropoff_zone,
        payment
    )

    results = {

        "kpis": calculate_kpis(filtered_df),

        "hourly": hourly_trip_demand(
            filtered_df
        ).toPandas(),

        "weekly": weekly_trip_demand(
            filtered_df
        ).toPandas(),

        "pickups": top_pickup_locations(
            filtered_df,
            zone_df
        ).toPandas(),

        "dropoffs": top_dropoff_locations(
            filtered_df,
            zone_df
        ).toPandas(),

        "daily": daily_revenue(
            filtered_df
        ).toPandas(),

        "payments": payment_analysis(
            filtered_df
        ).toPandas(),

        "distance": distance_fare_analysis(
            filtered_df
        ).toPandas(),

        "duration": trip_duration_analysis(
            filtered_df
        ).toPandas(),

        "duration_categories": duration_category_analysis(
            filtered_df
        ).toPandas()
    }

    return results


# ==================================================
# 7. COMMON CHART DESIGN
# ==================================================

def display_chart(fig, height=400):

    fig.update_layout(

        template="plotly_dark",

        height=height,

        paper_bgcolor=COLORS["panel"],

        plot_bgcolor=COLORS["panel"],

        font=dict(
            family="Arial",
            size=13,
            color=COLORS["text"]
        ),

        margin=dict(
            l=40,
            r=30,
            t=65,
            b=45
        ),

        hoverlabel=dict(
            bgcolor="#1D3049",
            font_color="#FFFFFF",
            bordercolor=COLORS["cyan"]
        ),

        xaxis=dict(
            gridcolor=COLORS["grid"]
        ),

        yaxis=dict(
            gridcolor=COLORS["grid"]
        )
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        config={
            "displayModeBar": True,
            "displaylogo": False,
            "responsive": True
        }
    )


# ==================================================
# 8. INITIALIZE DATA
# ==================================================

try:

    taxi_df, zone_df = get_source_data()

    options = get_options()

    quality = load_json_report(
        "quality_summary.json"
    )

except Exception as error:

    st.error(
        f"Dashboard initialization failed: {error}"
    )

    st.stop()


# ==================================================
# 9. JULY 2026 DATE OPTIONS
# ==================================================

from datetime import date

july_start = date(2026, 7, 1)
july_end = date(2026, 7, 31)

minimum_date = max(
    options["minimum_date"],
    july_start
)

maximum_date = min(
    options["maximum_date"],
    july_end
)

if minimum_date > maximum_date:

    st.error(
        "The dataset does not contain valid July 2026 dates."
    )

    st.stop()

available_dates = list(
    pd.date_range(
        start=minimum_date,
        end=maximum_date,
        freq="D"
    ).date
)


# ==================================================
# 10. DASHBOARD TITLE
# ==================================================

st.title("🚕 NYC Taxi Intelligence Platform")

st.caption(
    "Scalable Data Readiness and Urban Mobility Analytics"
)

st.divider()


# ==================================================
# 11. INITIALIZE FILTER STATE
# ==================================================

if "filters" not in st.session_state:

    st.session_state.filters = {

        "start": minimum_date,

        "end": maximum_date,

        "pickup_borough": "All",

        "dropoff_borough": "All",

        "pickup": "All",

        "dropoff": "All",

        "payment": "All"
    }

current_filters = st.session_state.filters

# Validate saved dates.

if current_filters["start"] not in available_dates:
    current_filters["start"] = minimum_date

if current_filters["end"] not in available_dates:
    current_filters["end"] = maximum_date

if current_filters["start"] > current_filters["end"]:
    current_filters["start"] = minimum_date
    current_filters["end"] = maximum_date


# ==================================================
# 12. GLOBAL DASHBOARD FILTERS
# ==================================================

st.subheader("🔎 Global Dashboard Filters")

st.info(
    "Available dataset: July 2026. "
    "Date selection is restricted to July 2026."
)

with st.form("global_filters"):

    st.markdown(
        "**📅 Select Date Range — July 2026**"
    )

    date_col1, date_col2 = st.columns(2)

    with date_col1:

        start_date = st.selectbox(
            "Start Date",
            options=available_dates,
            index=available_dates.index(
                current_filters["start"]
            ),
            format_func=lambda d: d.strftime("%d/%m/%Y")
        )

    with date_col2:

        end_date = st.selectbox(
            "End Date",
            options=available_dates,
            index=available_dates.index(
                current_filters["end"]
            ),
            format_func=lambda d: d.strftime("%d/%m/%Y")
        )

    st.divider()

    # Borough and zone filters.

    col1, col2 = st.columns(2)

    with col1:

        st.markdown("**Pickup Filters**")

        borough_options = (
            ["All"] + options["boroughs"]
        )

        pickup_borough_index = (
            borough_options.index(
                current_filters["pickup_borough"]
            )
            if current_filters["pickup_borough"] in borough_options
            else 0
        )

        pickup_borough = st.selectbox(
            "Pickup Borough",
            borough_options,
            index=pickup_borough_index
        )

        pickup_options = (
            ["All"] + options["zones"]
        )

        pickup_index = (
            pickup_options.index(
                current_filters["pickup"]
            )
            if current_filters["pickup"] in pickup_options
            else 0
        )

        pickup_zone = st.selectbox(
            "Pickup Zone",
            pickup_options,
            index=pickup_index
        )

    with col2:

        st.markdown("**Drop-off Filters**")

        dropoff_borough_index = (
            borough_options.index(
                current_filters["dropoff_borough"]
            )
            if current_filters["dropoff_borough"] in borough_options
            else 0
        )

        dropoff_borough = st.selectbox(
            "Drop-off Borough",
            borough_options,
            index=dropoff_borough_index
        )

        dropoff_options = (
            ["All"] + options["zones"]
        )

        dropoff_index = (
            dropoff_options.index(
                current_filters["dropoff"]
            )
            if current_filters["dropoff"] in dropoff_options
            else 0
        )

        dropoff_zone = st.selectbox(
            "Drop-off Zone",
            dropoff_options,
            index=dropoff_index
        )

    payment_options = (
        ["All"] + [
            str(value)
            for value in options["payment_types"]
        ]
    )

    payment_index = (
        payment_options.index(
            current_filters["payment"]
        )
        if current_filters["payment"] in payment_options
        else 0
    )

    payment = st.selectbox(
        "Payment Type",
        payment_options,
        index=payment_index
    )

    apply_filters = st.form_submit_button(
        "Apply Filters",
        use_container_width=True
    )


# ==================================================
# 13. APPLY FILTERS
# ==================================================

if apply_filters:

    if start_date > end_date:

        st.error(
            "Start date cannot be after end date."
        )

    else:

        st.session_state.filters = {

            "start": start_date,

            "end": end_date,

            "pickup_borough": pickup_borough,

            "dropoff_borough": dropoff_borough,

            "pickup": pickup_zone,

            "dropoff": dropoff_zone,

            "payment": payment
        }

        st.success(
            "Dashboard filters applied successfully!"
        )


filters = st.session_state.filters


# ==================================================
# 14. CALCULATE FILTERED ANALYTICS
# ==================================================

try:

    data = calculate_analytics(

        filters["start"],

        filters["end"],

        filters["pickup_borough"],

        filters["dropoff_borough"],

        filters["pickup"],

        filters["dropoff"],

        filters["payment"]
    )

except Exception as error:

    st.error(
        f"Analytics calculation failed: {error}"
    )

    st.stop()


kpis = data["kpis"]

hourly = data["hourly"]

weekly = data["weekly"]

pickups = data["pickups"]

dropoffs = data["dropoffs"]

daily = data["daily"]

payments = data["payments"]

distance = data["distance"]

duration = data["duration"]

duration_categories = data["duration_categories"]


st.caption(
    f"Showing data from "
    f"{filters['start'].strftime('%d/%m/%Y')} "
    f"to "
    f"{filters['end'].strftime('%d/%m/%Y')}"
)

st.divider()


# ==================================================
# 15. SIDEBAR NAVIGATION
# ==================================================

with st.sidebar:

    st.title("🚕 NYC TAXI")

    st.caption("URBAN MOBILITY INTELLIGENCE")

    st.divider()

    page = st.radio(
        "DASHBOARD NAVIGATION",
        [
            "Executive Overview",
            "Demand Intelligence",
            "Location Intelligence",
            "Revenue & Trip Analysis",
            "Data Quality"
        ]
    )

    st.divider()

    st.subheader("DATA SOURCE")

    st.write("NYC TLC Yellow Taxi")

    st.write("July 2026")

    st.divider()

    st.subheader("TECHNOLOGY")

    st.write("⚡ Apache Spark")

    st.write("📊 Plotly")

    st.write("🐍 Python")

    st.write("🖥️ Streamlit")


# ==================================================
# 16. EXECUTIVE OVERVIEW
# ==================================================

if page == "Executive Overview":

    st.subheader("Executive Overview")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Total Trips",
        f"{kpis['total_trips']:,}"
    )

    c2.metric(
        "Total Revenue",
        f"${kpis['total_revenue']:,.2f}"
    )

    c3.metric(
        "Average Trip Amount",
        f"${kpis['average_trip_amount']:.2f}"
    )

    c4.metric(
        "Average Distance",
        f"{kpis['average_distance']:.2f} mi"
    )

    st.divider()

    st.subheader("Hourly Taxi Demand")

    if not hourly.empty:

        fig = px.area(
            hourly,
            x="pickup_hour",
            y="total_trips",
            title="Taxi Demand by Hour",
            markers=True
        )

        fig.update_traces(
            line_color=COLORS["cyan"],
            fillcolor="rgba(34,211,238,0.15)"
        )

        fig.update_layout(
            xaxis_title="Pickup Hour",
            yaxis_title="Number of Trips",
            xaxis=dict(
                tickmode="linear",
                dtick=2
            )
        )

        display_chart(fig, 430)

    c1, c2 = st.columns(2)

    with c1:

        st.subheader("Top Pickup Locations")

        if not pickups.empty:

            fig = px.bar(
                pickups.head(5),
                x="total_pickups",
                y="zone_name",
                orientation="h",
                title="Top 5 Pickup Zones",
                color="total_pickups",
                color_continuous_scale="Blues"
            )

            fig.update_layout(
                yaxis={
                    "categoryorder": "total ascending"
                }
            )

            display_chart(fig)

    with c2:

        st.subheader("Daily Revenue Trend")

        if not daily.empty:

            fig = px.line(
                daily,
                x="trip_date",
                y="total_revenue",
                title="Daily Revenue",
                markers=True
            )

            fig.update_traces(
                line_color=COLORS["green"]
            )

            display_chart(fig)


# ==================================================
# 17. DEMAND INTELLIGENCE
# ==================================================

elif page == "Demand Intelligence":

    st.subheader("Demand Intelligence")

    c1, c2 = st.columns(2)

    with c1:

        if not hourly.empty:

            fig = px.bar(
                hourly,
                x="pickup_hour",
                y="total_trips",
                title="Trips by Hour",
                color="total_trips",
                color_continuous_scale="Teal"
            )

            display_chart(fig)

    with c2:

        if not weekly.empty:

            fig = px.bar(
                weekly,
                x="day_name",
                y="total_trips",
                title="Trips by Day of Week",
                color="total_trips",
                color_continuous_scale="Blues"
            )

            display_chart(fig)

    st.divider()

    st.subheader("Hourly Demand Data")

    st.dataframe(
        hourly,
        use_container_width=True,
        hide_index=True
    )


# ==================================================
# 18. LOCATION INTELLIGENCE
# ==================================================

elif page == "Location Intelligence":

    st.subheader("Location Intelligence")

    c1, c2 = st.columns(2)

    with c1:

        if not pickups.empty:

            fig = px.bar(
                pickups,
                x="total_pickups",
                y="zone_name",
                orientation="h",
                color="borough",
                title="Top Pickup Zones"
            )

            fig.update_layout(
                yaxis={
                    "categoryorder": "total ascending"
                }
            )

            display_chart(fig)

    with c2:

        if not dropoffs.empty:

            fig = px.bar(
                dropoffs,
                x="total_dropoffs",
                y="zone_name",
                orientation="h",
                color="borough",
                title="Top Drop-off Zones"
            )

            fig.update_layout(
                yaxis={
                    "categoryorder": "total ascending"
                }
            )

            display_chart(fig)

    st.divider()

    st.subheader("Pickup Location Details")

    st.dataframe(
        pickups,
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Drop-off Location Details")

    st.dataframe(
        dropoffs,
        use_container_width=True,
        hide_index=True
    )


# ==================================================
# 19. REVENUE AND TRIP ANALYSIS
# ==================================================

elif page == "Revenue & Trip Analysis":

    st.subheader("Revenue and Trip Analysis")

    c1, c2 = st.columns(2)

    with c1:

        if not daily.empty:

            fig = px.area(
                daily,
                x="trip_date",
                y="total_revenue",
                title="Daily Revenue Trend"
            )

            fig.update_traces(
                line_color=COLORS["cyan"],
                fillcolor="rgba(34,211,238,0.18)"
            )

            display_chart(fig)

    with c2:

        if not payments.empty:

            fig = px.pie(
                payments,
                names="payment_type",
                values="total_trips",
                title="Trips by Payment Type",
                hole=0.55,
                color_discrete_sequence=[
                    COLORS["cyan"],
                    COLORS["green"],
                    COLORS["purple"],
                    COLORS["orange"],
                    COLORS["blue"]
                ]
            )

            display_chart(fig)

    st.divider()

    st.subheader("Distance and Fare Analysis")

    if not distance.empty:

        fig = px.bar(
            distance,
            x="distance_range",
            y="average_fare",
            color="total_trips",
            title="Average Fare by Trip Distance",
            text_auto=".2f",
            color_continuous_scale="Teal"
        )

        fig.update_layout(
            xaxis_title="Distance Range",
            yaxis_title="Average Fare ($)"
        )

        display_chart(fig)

    c1, c2 = st.columns(2)

    with c1:

        st.subheader("Trip Duration")

        if not duration.empty:

            st.metric(
                "Average Duration",
                f"{duration['average_duration_minutes'].iloc[0]:.2f} minutes"
            )

            st.metric(
                "Average Speed",
                f"{duration['average_speed_mph'].iloc[0]:.2f} mph"
            )

    with c2:

        st.subheader("Trip Duration Categories")

        if not duration_categories.empty:

            fig = px.bar(
                duration_categories,
                x="duration_category",
                y="total_trips",
                title="Trips by Duration Category",
                color="total_trips",
                color_continuous_scale="Blues"
            )

            display_chart(fig)


# ==================================================
# 20. DATA QUALITY
# ==================================================

elif page == "Data Quality":

    st.subheader("Data Quality and Readiness")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Original Records",
        f"{quality['original_records']:,}"
    )

    c2.metric(
        "Cleaned Records",
        f"{quality['cleaned_records']:,}"
    )

    c3.metric(
        "Removed Records",
        f"{quality['removed_records']:,}"
    )

    c4.metric(
        "Retention Rate",
        f"{quality['retained_percentage']:.2f}%"
    )

    st.divider()

    fig = go.Figure(
        data=[
            go.Pie(
                labels=[
                    "Retained Records",
                    "Removed Records"
                ],
                values=[
                    quality["cleaned_records"],
                    quality["removed_records"]
                ],
                hole=0.58,
                marker=dict(
                    colors=[
                        COLORS["green"],
                        COLORS["red"]
                    ]
                )
            )
        ]
    )

    fig.update_layout(
        title="Record Retention Distribution"
    )

    display_chart(fig)

    st.divider()

    st.subheader("Cleaning Summary")

    st.write(
        f"Out of {quality['original_records']:,} original records, "
        f"{quality['cleaned_records']:,} records were retained."
    )

    st.write(
        "Cleaning checks include trip distance, fare amount, "
        "total amount, passenger count, and pickup/drop-off time."
    )


# ==================================================
# 21. FOOTER
# ==================================================

st.divider()

st.caption(
    "NYC Taxi Intelligence Platform | "
    "Apache Spark + Streamlit + Plotly | "
    "Academic Capstone Project"
)
