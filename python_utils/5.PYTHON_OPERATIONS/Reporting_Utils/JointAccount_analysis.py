import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
import re

# ============================================================
# CONFIG
# ============================================================

CSV_FILE = r"/Users/rijinthomas/Downloads/JOINT_Analysis.csv"

# ============================================================
# LOAD DATA
# ============================================================

df = pd.read_csv(CSV_FILE)
RAW_ROW_COUNT = len(df)  # keep the true original count for reconciliation

print("\n========== FILE INFO ==========")
print("Rows:", RAW_ROW_COUNT)
print("Columns:")
print(df.columns.tolist())
print("================================")

# ============================================================
# DETECT ACCOUNT COLUMN
# ============================================================

if "account_id" in df.columns:
    ACCOUNT_COL = "account_id"
elif "accountID" in df.columns:
    ACCOUNT_COL = "accountID"
else:
    ACCOUNT_COL = df.columns[0]
    print(
        f"\n[WARNING] No 'account_id' or 'accountID' column found. "
        f"Falling back to first column '{ACCOUNT_COL}' as the account identifier. "
        f"Verify this is correct — counts will be wrong if it isn't a unique ID.\n"
    )

# ============================================================
# CLEAN BALANCE
# ============================================================

df["balance"] = (
    df["balance"]
    .astype(str)
    .str.replace(",", "", regex=False)
    .str.replace("$", "", regex=False)
    .str.replace("NULL", "", regex=False)
    .str.strip()
)

df["balance"] = pd.to_numeric(
    df["balance"],
    errors="coerce"
).fillna(0)

# ============================================================
# ROBUST DATE PARSING (evidence-based, not guess-order-based)
# ============================================================
#
# The previous version tried "%d/%m/%Y" before "%m/%d/%Y" on every row.
# For ambiguous dates (e.g. 03/04/2024) this silently picked the FIRST
# format that happened to parse, regardless of which one was actually
# correct — misassigning rows to the wrong month with no error raised.
#
# This version instead inspects the raw strings to determine which
# format is actually in use, using unambiguous rows as evidence
# (e.g. a row like 25/03/2024 can only be day-first).

date_col = "second_user_created"
raw_dates = df[date_col].astype(str).str.strip()

# Split into ISO-style (has '-') vs slash-style (has '/') since these
# don't collide and can each be parsed with confidence.
is_iso = raw_dates.str.match(r"^\d{4}-\d{2}-\d{2}")
is_slash = raw_dates.str.match(r"^\d{1,2}/\d{1,2}/\d{4}")

parsed = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")

# --- ISO formats (unambiguous) ---
if is_iso.any():
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"]:
        mask = is_iso & parsed.isna()
        if mask.any():
            parsed.loc[mask] = pd.to_datetime(
                raw_dates[mask], format=fmt, errors="coerce"
            )

# --- Slash formats: determine day-first vs month-first from evidence ---
if is_slash.any():
    slash_vals = raw_dates[is_slash].str.extract(r"^(\d{1,2})/(\d{1,2})/")
    first_part = pd.to_numeric(slash_vals[0], errors="coerce")
    second_part = pd.to_numeric(slash_vals[1], errors="coerce")

    # A first-component > 12 can only be a day -> format is day-first.
    # A second-component > 12 can only be a day -> format is month-first.
    day_first_evidence = (first_part > 12).sum()
    month_first_evidence = (second_part > 12).sum()

    if day_first_evidence > 0 and month_first_evidence > 0:
        print(
            "\n[WARNING] Found evidence of BOTH day-first and month-first "
            "date strings in the same column. This means the source data "
            "mixes formats — parsed months may not be fully reliable. "
            "Recommend checking the export source.\n"
        )

    # Pick whichever format has more (or any) supporting evidence.
    # Default to day-first (AU convention) if there's no evidence either way.
    dayfirst = day_first_evidence >= month_first_evidence

    fmt_candidates = (
        ["%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y"]
        if dayfirst else
        ["%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y"]
    )

    print(
        f"Detected slash-date format: {'day-first (DD/MM/YYYY)' if dayfirst else 'month-first (MM/DD/YYYY)'} "
        f"(day-first evidence: {day_first_evidence}, month-first evidence: {month_first_evidence})"
    )

    for fmt in fmt_candidates:
        mask = is_slash & parsed.isna()
        if mask.any():
            parsed.loc[mask] = pd.to_datetime(
                raw_dates[mask], format=fmt, errors="coerce"
            )

# --- Anything left over: last-resort flexible parse, dayfirst=True (AU) ---
mask = parsed.isna()
if mask.any():
    parsed.loc[mask] = pd.to_datetime(
        raw_dates[mask], dayfirst=True, errors="coerce"
    )

df[date_col] = parsed

# ============================================================
# DATE VALIDATION
# ============================================================

valid_dates = df[date_col].notna().sum()
invalid_dates = df[date_col].isna().sum()

print("\n========== DATE VALIDATION ==========")
print("Total Rows (raw CSV):", RAW_ROW_COUNT)
print("Valid Dates  :", valid_dates)
print("Invalid Dates:", invalid_dates)

if invalid_dates > 0:
    print("\nSample rows with unparseable dates:")
    print(df.loc[df[date_col].isna(), [date_col]].head(10))

if valid_dates > 0:
    print("\nMin Date     :", df[date_col].min())
    print("Max Date     :", df[date_col].max())

print("\nSample Parsed Dates:")
print(df[[date_col]].head(10))
print("=====================================")

# ============================================================
# STOP IF NO DATES PARSED
# ============================================================

if valid_dates == 0:
    raise Exception(
        "No dates could be parsed. Check the actual format in second_user_created."
    )

# ============================================================
# KEEP ONLY VALID DATES
# ============================================================

df = df[df[date_col].notna()].copy()

# ============================================================
# FUNDING FLAG
# ============================================================

df["funded"] = (
    df["balance"] > 0
).astype(int)

# ============================================================
# MONTH BUCKET
# ============================================================

df["month"] = (
    df[date_col]
    .dt.to_period("M")
    .dt.to_timestamp()
)

# ============================================================
# MONTH CHECK
# ============================================================

print("\n========== MONTH CHECK ==========")

month_check = (
    df["month"]
    .dt.strftime("%Y-%m")
    .value_counts()
    .sort_index()
)

print(month_check)
print("=================================\n")

# ============================================================
# AGGREGATION
# ============================================================

monthly = (
    df.groupby("month")
      .agg(
          Total_Accounts=(ACCOUNT_COL, "count"),
          Funded_Accounts=("funded", "sum"),
          Funded_Value=("balance", "sum")
      )
      .sort_index()
)

monthly["Funded_Pct"] = np.where(
    monthly["Total_Accounts"] > 0,
    monthly["Funded_Accounts"]
    / monthly["Total_Accounts"]
    * 100,
    0
)

# ============================================================
# KPI VALUES
# ============================================================

TOTAL_ACCOUNTS = len(df)  # rows with a valid, parsed date

FUNDED_ACCOUNTS = int(
    df["funded"].sum()
)

FUNDED_VALUE = float(
    df["balance"].sum()
)

FUNDED_PCT = (
    FUNDED_ACCOUNTS / TOTAL_ACCOUNTS * 100
    if TOTAL_ACCOUNTS > 0
    else 0
)

# ============================================================
# VALIDATION
# ============================================================

print("\n========== RECONCILIATION ==========")
print("Raw CSV Rows       :", RAW_ROW_COUNT)
print("Rows Dropped (bad date):", RAW_ROW_COUNT - TOTAL_ACCOUNTS)
print("Accounts Used in Chart:", TOTAL_ACCOUNTS)
print("Chart Accounts (sum)  :", monthly["Total_Accounts"].sum())
print("Funded Value        :", FUNDED_VALUE)
print("====================================")

# ============================================================
# X-AXIS LABELS
# ============================================================

month_labels = [
    m.strftime("%Y-%m")
    for m in monthly.index
]

x = np.arange(len(monthly))

# ============================================================
# VISUAL STYLE
# ============================================================

plt.rcParams["font.family"] = "DejaVu Sans"

COLOR_GREY = "#94A3B8"      # Total Accounts
COLOR_TEAL = "#0E9F8E"      # Funded Accounts / Funded %
COLOR_BLUE = "#2563EB"      # Funded Value
COLOR_TITLE = "#0F172A"
COLOR_LABEL = "#64748B"

# ============================================================
# FIGURE
# ============================================================

fig = plt.figure(
    figsize=(18, 11),
    facecolor="white"
)

# ============================================================
# DASHBOARD TITLE
# ============================================================

fig.text(
    0.06, 0.97,
    "Joint Account Portfolio Performance",
    fontsize=22, fontweight="bold", color=COLOR_TITLE
)

# ============================================================
# KPI HEADER (plain text, label above value, no boxes)
# ============================================================

kpi_x = [0.08, 0.32, 0.56, 0.80]

kpis = [
    ("TOTAL ACCOUNTS", f"{TOTAL_ACCOUNTS:,}", COLOR_GREY),
    ("FUNDED ACCOUNTS", f"{FUNDED_ACCOUNTS:,}", COLOR_TEAL),
    ("FUNDED %", f"{FUNDED_PCT:.1f}%", COLOR_TEAL),
    (
        "TOTAL FUNDED VALUE",
        f"${FUNDED_VALUE/1_000_000:.2f}M" if FUNDED_VALUE >= 1_000_000
        else f"${FUNDED_VALUE:,.0f}",
        COLOR_BLUE
    ),
]

for xpos, (label, value, color) in zip(kpi_x, kpis):
    fig.text(xpos, 0.90, label, fontsize=11, fontweight="bold",
              color=COLOR_LABEL)
    fig.text(xpos, 0.865, value, fontsize=22, fontweight="bold", color=color)

# ============================================================
# TOP CHART
# ============================================================

ax1 = plt.subplot2grid((3, 1), (0, 0), rowspan=2)

bar_width = 0.55
funded_width = 0.28

ax1.bar(
    x,
    monthly["Total_Accounts"],
    width=bar_width,
    color=COLOR_GREY,
    label="Total Accounts",
    zorder=3
)

ax1.bar(
    x + bar_width / 2 - funded_width / 2,
    monthly["Funded_Accounts"],
    width=funded_width,
    color=COLOR_TEAL,
    label="Funded Accounts",
    zorder=4
)

y_top = max(monthly["Total_Accounts"].max(), 1)
label_offset = y_top * 0.03

for i, total in enumerate(monthly["Total_Accounts"]):
    if total <= 0:
        continue
    ax1.text(
        i, total + label_offset,
        f"{int(total)}",
        ha="center", va="bottom", fontsize=10, fontweight="bold", color=COLOR_TITLE
    )

for i, (funded, pct) in enumerate(zip(monthly["Funded_Accounts"], monthly["Funded_Pct"])):
    # Always label — including months where funded is 0 — with count
    # and the funded % of that month's total, matching the reference.
    label = f"{int(funded)}\n({pct:.0f}%)" if funded > 0 else "0"
    ax1.text(
        i + bar_width / 2 - funded_width / 2, funded + label_offset,
        label,
        ha="center", va="bottom", fontsize=9, fontweight="bold", color=COLOR_TEAL
    )

ax1.set_ylim(0, y_top * 1.22)
ax1.set_title(
    "Monthly Secondary User Account Growth & Funding Rate",
    fontsize=14, fontweight="bold", color=COLOR_TITLE, loc="left", pad=12
)
ax1.set_ylabel("Number of Accounts", fontsize=10, color=COLOR_LABEL)
ax1.set_xticks(x)
ax1.set_xticklabels([])
ax1.set_xlim(-0.7, len(x) - 0.3)
ax1.grid(axis="x", color="#E2E8F0", linewidth=0.8, zorder=0)
ax1.grid(axis="y", color="#F1F5F9", linewidth=0.8, zorder=0)
ax1.spines[["top", "right", "left"]].set_visible(False)
ax1.tick_params(left=False)
ax1.legend(frameon=False, loc="upper right")

# ============================================================
# BOTTOM CHART
# ============================================================

ax2 = plt.subplot2grid((3, 1), (2, 0))

ax2.plot(
    x,
    monthly["Funded_Value"],
    color=COLOR_BLUE,
    linewidth=2.5,
    marker="o",
    markersize=5,
    zorder=3
)

ax2.fill_between(
    x,
    monthly["Funded_Value"],
    color=COLOR_BLUE,
    alpha=0.08,
    zorder=2
)

for i, val in enumerate(monthly["Funded_Value"]):

    # Every month gets a label now — previously months with $0 funded
    # value were skipped entirely, which on the chart looked like a
    # missing/unlabeled data point rather than a genuine $0.
    if val <= 0:
        label = "$0K"
    elif val >= 1_000_000:
        label = f"${val/1_000_000:.1f}M"
    elif val >= 1000:
        label = f"${val/1000:.0f}K"
    else:
        # Small non-zero values under $1,000 previously rounded to
        # "$0K", which looked identical to an actual $0 month — show
        # exact dollars instead so it's never confused with zero.
        label = f"${val:,.0f}"

    ax2.annotate(
        label,
        (i, val),
        textcoords="offset points",
        xytext=(0, 10),
        ha="center",
        fontsize=9,
        fontweight="bold",
        color=COLOR_BLUE
    )

ax2.set_title(
    "Total Funded Balance Growth Trend ($)",
    fontsize=14, fontweight="bold", color=COLOR_TITLE, loc="left", pad=12
)
ax2.set_xticks(x)
ax2.set_xticklabels(
    month_labels,
    rotation=45,
    ha="right",
    fontsize=9
)
ax2.set_xlim(-0.7, len(x) - 0.3)
ax2.set_xlabel("Month", fontsize=10, color=COLOR_LABEL)
ax2.set_ylabel("Balance Value ($)", fontsize=10, color=COLOR_LABEL)
ax2.grid(axis="x", color="#E2E8F0", linewidth=0.8, linestyle="--", zorder=0)
ax2.grid(axis="y", color="#F1F5F9", linewidth=0.8, linestyle="--", zorder=0)
ax2.spines[["top", "right", "left"]].set_visible(False)
ax2.tick_params(left=False)

ax2.yaxis.set_major_formatter(
    FuncFormatter(
        lambda y, pos:
        f"${y/1_000_000:.1f}M"
        if y >= 1_000_000
        else f"${y/1000:.0f}K"
    )
)

plt.tight_layout(rect=[0, 0, 1, 0.86])
plt.show()