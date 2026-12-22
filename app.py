import os

import boto3
import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

BUCKET = os.getenv("HEALTHCARE_BUCKET", "bansari-healthcare-metrics")
REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

st.set_page_config(page_title="Healthcare Metrics", page_icon="🏥", layout="wide")

@st.cache_data(ttl=300, show_spinner="Loading Gold Delta tables...")
def load_gold(table_name):
    session = boto3.Session(region_name=REGION)
    credentials = session.get_credentials()
    if credentials is None:
        raise RuntimeError("No AWS credentials found. Configure your AWS CLI profile first.")
    frozen = credentials.get_frozen_credentials()
    options = {
        "AWS_REGION": REGION,
        "AWS_ACCESS_KEY_ID": frozen.access_key,
        "AWS_SECRET_ACCESS_KEY": frozen.secret_key,
    }
    if frozen.token:
        options["AWS_SESSION_TOKEN"] = frozen.token
    return DeltaTable(
        f"s3://{BUCKET}/gold/{table_name}/",
        storage_options=options,
    ).to_pandas()


def ratio(numerator, denominator):
    if pd.isna(numerator) or pd.isna(denominator) or denominator <= 0:
        return None
    return numerator / denominator


def fmt(value, decimals=2, suffix=""):
    return "N/A" if value is None or pd.isna(value) else f"{value:,.{decimals}f}{suffix}"


def chart(fig):
    fig.update_layout(
        template="plotly_white",
        colorway=["#137C80", "#4C78A8", "#F2A65A"],
        margin=dict(l=15, r=15, t=45, b=15),
        legend_title_text="",
    )
    st.plotly_chart(fig, use_container_width=True)


st.title("Healthcare Staffing & Facility Metrics")
st.caption("Nursing home analytics · PBJ Q2 2024 · Provider snapshot October 2024")

with st.sidebar:
    st.header("Filters")
    if st.button("Refresh Gold data", use_container_width=True):
        load_gold.clear()
        st.rerun()

try:
    states = load_gold("state_summary")
    facility = load_gold("facility_analytical")
    monthly = load_gold("facility_monthly")
except Exception as exc:
    st.error("Could not load the Gold Delta tables. Verify the S3 paths, AWS credentials and read permissions.")
    st.caption(f"Error type: {type(exc).__name__}")
    st.stop()

state_options = sorted(set(states["state"].dropna()) | set(facility["state"].dropna()))
selected = st.sidebar.multiselect("State / territory", state_options, default=state_options)
if not selected:
    st.info("Select at least one state or territory.")
    st.stop()

states = states[states["state"].isin(selected)].copy()
facility = facility[facility["state"].isin(selected)].copy()
monthly = monthly[monthly["state"].isin(selected)].copy()

util = ratio(states["total_average_daily_residents"].sum(min_count=1),
             states["total_certified_beds"].sum(min_count=1))
hprd = ratio(states["total_nursing_hours"].sum(min_count=1),
             states["total_resident_days"].sum(min_count=1))
hours = monthly["total_nursing_hours"].sum(min_count=1)
employee_ratio = ratio(monthly["total_employee_hours"].sum(min_count=1),
                       monthly["total_contract_hours"].sum(min_count=1))

a, b, c, d = st.columns(4)
a.metric("Bed utilization", fmt(None if util is None else util * 100, 1, "%"))
b.metric("Hours per resident-day", fmt(hprd))
c.metric("Eligible nursing hours", fmt(hours, 0))
d.metric("Employee / contract", fmt(employee_ratio, 1, ":1"))

st.caption(
    "Staffing metrics exclude invalid or LPN-anomaly facility-days from both numerator and denominator. "
    "Bed utilization excludes facilities with missing resident counts or nonpositive bed capacity."
)

tabs = st.tabs(["Bed utilization", "Staffing intensity", "Monthly hours", "Employee vs contract", "Readmissions"])

with tabs[0]:
    st.subheader("Bed utilization by state")
    st.caption("Weighted rate = total average daily residents ÷ total certified beds × 100.")
    data = states.dropna(subset=["bed_utilization_percent"]).sort_values("bed_utilization_percent", ascending=False)
    chart(px.bar(data, x="state", y="bed_utilization_percent",
                 labels={"state": "State", "bed_utilization_percent": "Bed utilization (%)"},
                 hover_data=["total_certified_beds", "total_average_daily_residents"],
                 color_discrete_sequence=["#137C80"]))

with tabs[1]:
    st.subheader("Nursing hours per resident-day by state")
    st.caption("Weighted staffing hours divided by resident-days. This is staffing intensity, not a nurse headcount ratio.")
    data = states.dropna(subset=["hours_per_resident_day"]).sort_values("hours_per_resident_day", ascending=False)
    chart(px.bar(data, x="state", y="hours_per_resident_day",
                 labels={"state": "State", "hours_per_resident_day": "Hours / resident-day"},
                 color_discrete_sequence=["#4C78A8"]))
    st.subheader("Facility staffing comparison")
    low = facility.dropna(subset=["hours_per_resident_day"]).query("total_resident_days > 0").nsmallest(10, "hours_per_resident_day")
    st.dataframe(low[["CCN", "provider_name", "state", "eligible_days", "total_resident_days", "hours_per_resident_day"]],
                 hide_index=True, use_container_width=True)

with tabs[2]:
    st.subheader("Monthly nursing hours")
    if monthly.empty:
        st.info("No monthly staffing records for your selection.")
    else:
        monthly["period"] = pd.to_datetime(
            {"year": monthly["year"], "month": monthly["month"], "day": 1}
        ).dt.strftime("%Y-%m")
        trend = monthly.groupby("period", as_index=False)["total_nursing_hours"].sum(min_count=1)
        chart(px.line(trend, x="period", y="total_nursing_hours", markers=True,
                      labels={"period": "Month", "total_nursing_hours": "Eligible nursing hours"}))
        by_state = monthly.groupby(["state", "period"], as_index=False)["total_nursing_hours"].sum(min_count=1)
        chart(px.bar(by_state, x="state", y="total_nursing_hours", color="period", barmode="group",
                     labels={"state": "State", "total_nursing_hours": "Hours", "period": "Month"}))

with tabs[3]:
    st.subheader("Employee vs. contract staffing hours")
    st.caption("Hours-based comparison, not a count of employees or contractors.")
    comparison = monthly.groupby("state", as_index=False)[["total_employee_hours", "total_contract_hours"]].sum(min_count=1)
    comparison["employee_contract_ratio"] = comparison["total_employee_hours"].div(
        comparison["total_contract_hours"].where(comparison["total_contract_hours"] > 0)
    )
    long_data = comparison.melt(id_vars="state", value_vars=["total_employee_hours", "total_contract_hours"],
                                var_name="staff_type", value_name="hours")
    long_data["staff_type"] = long_data["staff_type"].map({
        "total_employee_hours": "Employee", "total_contract_hours": "Contract"
    })
    chart(px.bar(long_data, x="state", y="hours", color="staff_type", barmode="group",
                 labels={"state": "State", "hours": "Hours", "staff_type": "Staff type"}))
    st.dataframe(comparison, use_container_width=True, hide_index=True)
    st.caption("Ratio is N/A when contract hours are zero.")

with tabs[4]:
    st.subheader("Staffing intensity and historical readmissions")
    st.warning("Staffing: Q2 2024. Readmissions: FY 2022. This comparison is an association, not a causal or same-period analysis.")
    x = "hours_per_resident_day"
    y = "fy_2022_risk_standardized_readmission_rate"
    paired = facility.dropna(subset=[x, y]).copy()
    paired = paired[paired[y].between(0, 1)]
    if len(paired) < 2:
        st.info("Not enough matched facilities for correlation.")
    else:
        r = paired[x].corr(paired[y])
        p, q = st.columns(2)
        p.metric("Pearson correlation", fmt(r, 3))
        q.metric("Matched facilities", f"{len(paired):,}")
        paired["readmission_percent"] = paired[y] * 100
        chart(px.scatter(paired, x=x, y="readmission_percent", hover_data=["CCN", "provider_name", "state"],
                         labels={x: "Nursing hours / resident-day", "readmission_percent": "FY 2022 readmission rate (%)"},
                         opacity=.5, color_discrete_sequence=["#137C80"]))

with st.expander("Download filtered Gold data"):
    for df, label in [(states, "state_summary"), (facility, "facility_analytical"), (monthly, "facility_monthly")]:
        st.download_button(
            f"Download {label}", df.to_csv(index=False).encode("utf-8"),
            file_name=f"{label}.csv", mime="text/csv", key=label,
        )
