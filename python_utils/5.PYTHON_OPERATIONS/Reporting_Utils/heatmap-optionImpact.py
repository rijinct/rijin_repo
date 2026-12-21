
# criteria_measure_heatmap.py
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import matplotlib as mpl
import textwrap
from matplotlib.gridspec import GridSpec

# -----------------------------
# Global style: 12pt fonts
# -----------------------------
mpl.rcParams['font.size'] = 12
mpl.rcParams['axes.titlesize'] = 12
mpl.rcParams['axes.labelsize'] = 12
mpl.rcParams['xtick.labelsize'] = 12
mpl.rcParams['ytick.labelsize'] = 12
mpl.rcParams['legend.fontsize'] = 12

# -----------------------------
# Wrapping utility
# -----------------------------
WRAP_WIDTH = 44  # characters per line for y-tick labels
def wrap_label(s, width=WRAP_WIDTH):
    """Wrap a long string to multiple lines for axis tick labels."""
    if s is None:
        return ""
    return textwrap.fill(str(s), width=width, break_long_words=False, break_on_hyphens=False)

# -----------------------------
# Rubric: score → definition per criterion
# -----------------------------
RUBRIC = {
    "Architecture and Standards Alignment": {
        "question": "How well does the solution align with the enterprise architecture reference models and standards?",
        1: "Does not align with any reference models or standards.",
        2: "Partially aligns with a few reference models or standards.",
        3: "Aligns with most reference models and standards but has some discrepancies.",
        4: "Aligns closely with almost all reference models and standards.",
        5: "Fully aligns with all enterprise architecture reference models and standards."
    },
    "Business Requirements": {
        "question": "How well does the solution meet the business objectives and requirements?",
        1: "Does not meet any business objectives or requirements.",
        2: "Meets a few business objectives and requirements but has significant gaps.",
        3: "Meets more than half of the business objectives and requirements but still has notable gaps.",
        4: "Meets most business objectives and requirements with minor gaps.",
        5: "Fully meets all business objectives and requirements."
    },
    "Risk": {
        "question": "Is the solution low risk based on the risks identified?",
        1: "The solution poses very high risk based on identified factors.",
        2: "The solution has high risk in several areas identified.",
        3: "The solution has moderate risk, some areas of concern are identified.",
        4: "The solution has low risk in most areas, but there are a few concerns.",
        5: "The solution is very low risk based on all risks identified."
    },
    "Business Impact": {
        "question": "How well does the solution align with existing business practices, culture and knowledge?",
        1: "Does not align with current business practices, culture, or knowledge and may be disruptive.",
        2: "Aligns slightly with business practices, culture, or knowledge but requires significant changes or adjustments.",
        3: "Aligns moderately with business practices, culture, and knowledge, some areas may require adjustments or change management strategies.",
        4: "Aligns closely with most business practices, culture, and knowledge with only minor areas of adjustment needed.",
        5: "Perfectly aligns with existing business practices, culture, and knowledge without needing any adjustments."
    }
}

# -----------------------------
# 1) Data aligned to the rubric (edit scores only)
# -----------------------------
rows = [
    ("Architecture and Standards Alignment", RUBRIC["Architecture and Standards Alignment"]["question"], 4, 3),
    ("Business Requirements",               RUBRIC["Business Requirements"]["question"],               4, 3),
    ("Risk",                                RUBRIC["Risk"]["question"],                                3, 4),
    ("Business Impact",                     RUBRIC["Business Impact"]["question"],                     4, 4),
]
df = pd.DataFrame(rows, columns=[
    "Criteria", "Measure",
    "Option 1 Score (1–5)", "Option 2 Score (1–5)"
])

# Derive rubric definition text per option from the score (optional; printed later)
def score_to_definition(criterion: str, score: int) -> str:
    if pd.isna(score):
        return ""
    s = int(score)
    return RUBRIC[criterion].get(s, "")
df["Option 1 Definition"] = [score_to_definition(c, s) for c, s in zip(df["Criteria"], df["Option 1 Score (1–5)"])]
df["Option 2 Definition"] = [score_to_definition(c, s) for c, s in zip(df["Criteria"], df["Option 2 Score (1–5)"])]

# -----------------------------
# 2) Prepare long-indexed frames for plotting
# -----------------------------
df["row"] = list(zip(df["Criteria"], df["Measure"]))
df = df.set_index("row")
opt1 = df["Option 1 Score (1–5)"]
opt2 = df["Option 2 Score (1–5)"]
row_index = pd.MultiIndex.from_tuples(df.index.tolist(), names=["Criteria", "Measure"])
opt1_df = pd.DataFrame({"Score": opt1.reindex(row_index).values}, index=row_index)
opt2_df = pd.DataFrame({"Score": opt2.reindex(row_index).values}, index=row_index)

# Pre-wrap the y-tick labels (measures)
wrapped_measures = [wrap_label(m) for (_, m) in opt1_df.index]

# Compute criterion block boundaries (for separators and left axis labels)
criteria = [c for (c, _) in opt1_df.index]
boundaries = [0]
for i in range(1, len(criteria)):
    if criteria[i] != criteria[i-1]:
        boundaries.append(i)
boundaries.append(len(criteria))

# -----------------------------
# 3) Figure layout with a dedicated left column for group labels
# -----------------------------
LEFT_COL_FRACTION = 0.23  # width fraction for the left labels column
FIGSIZE = (16, 9)

sns.set(style="whitegrid")
fig = plt.figure(figsize=FIGSIZE, constrained_layout=False)
gs = GridSpec(nrows=1, ncols=3, width_ratios=[LEFT_COL_FRACTION, 1, 1], wspace=0.25, figure=fig)

# Left axis for criterion group labels (no data)
ax_left = fig.add_subplot(gs[0, 0])
ax1 = fig.add_subplot(gs[0, 1], sharey=ax_left)  # Option 1
ax2 = fig.add_subplot(gs[0, 2], sharey=ax_left)  # Option 2

# -----------------------------
# Render LEFT axis: criterion headers centered against blocks
# -----------------------------
ax_left.set_xlim(0, 1)
ax_left.set_ylim(len(criteria), 0)
ax_left.set_xticks([])
ax_left.set_yticks(range(len(wrapped_measures)))
ax_left.set_yticklabels(wrapped_measures)  # temporarily set to same y scale
ax_left.tick_params(axis='y', length=0)     # hide ticks—just using y coords

# Clear any yticklabels on the left axis; we will draw criterion names instead.
ax_left.set_yticklabels([])
ax_left.spines[['top', 'right', 'left', 'bottom']].set_visible(False)

# Draw criterion names centered per block on the LEFT axis
for b_start, b_end in zip(boundaries[:-1], boundaries[1:]):
    block_name = criteria[b_start]
    y_mid = b_start + (b_end - b_start) / 2.0
    ax_left.text(
        0.98, y_mid,
        block_name,
        rotation=90, va="center", ha="right",
        fontsize=12, fontweight="bold", color="#333",
        transform=ax_left.transData,
    )

# -----------------------------
# Heatmap 1: Option 1 (right of left labels)
# -----------------------------
z1 = opt1_df["Score"].values.reshape(-1, 1)
hm1 = sns.heatmap(
    z1,
    ax=ax1,
    cmap="RdYlGn",        # 1=red (poor) → 5=green (excellent)
    vmin=1, vmax=5,
    annot=True, fmt=".0f",
    linewidths=0.5, linecolor="white",
    cbar_kws={"label": "Score (1–5; higher is better)"},
    xticklabels=["Score"],
    yticklabels=wrapped_measures,
)

ax1.set_title("Option 1 (Score 1–5)", fontweight="bold", fontsize=12)
ax1.set_xlabel("")
ax1.set_ylabel("")
ax1.tick_params(axis='y', which='major', pad=10)
for t in ax1.get_yticklabels():
    t.set_rotation(0)
    t.set_fontweight("bold")
    t.set_fontsize(12)
for t in ax1.get_xticklabels():
    t.set_fontweight("bold")
    t.set_fontsize(12)

# Draw light separators at block boundaries (optional visual aid)
for b_start in boundaries[1:-1]:
    ax1.hlines(b_start, -0.5, 0.5, colors="#bdbdbd", linewidth=1)

# -----------------------------
# Heatmap 2: Option 2
# -----------------------------
z2 = opt2_df["Score"].values.reshape(-1, 1)
hm2 = sns.heatmap(
    z2,
    ax=ax2,
    cmap="RdYlGn",
    vmin=1, vmax=5,
    annot=True, fmt=".0f",
    linewidths=0.5, linecolor="white",
    cbar_kws={"label": "Score (1–5; higher is better)"},
    xticklabels=["Score"],
    yticklabels=wrapped_measures,
)

ax2.set_title("Option 2 (Score 1–5)", fontweight="bold", fontsize=12)
ax2.set_xlabel("")
ax2.set_ylabel("")
ax2.tick_params(axis='y', which='major', pad=10)
for t in ax2.get_yticklabels():
    t.set_rotation(0)
    t.set_fontweight("bold")
    t.set_fontsize(12)
for t in ax2.get_xticklabels():
    t.set_fontweight("bold")
    t.set_fontsize(12)

for b_start in boundaries[1:-1]:
    ax2.hlines(b_start, -0.5, 0.5, colors="#bdbdbd", linewidth=1)

# Remove rotated criteria inside the heatmap axes (we're using the left axis instead)
# (Nothing to remove because we didn't add them in this version.)

# -----------------------------
# Overall title and layout tweaks
# -----------------------------
fig.suptitle("Architecture Scoring Template — Heatmap (1=Poor → 5=Excellent)", fontweight="bold", fontsize=12)
# Make room on the left for wrapped labels and the criterion header column
plt.subplots_adjust(left=0.06, right=0.98, top=0.92, bottom=0.06)

# Save/Show
plt.savefig("architecture_scoring_heatmap.png", dpi=220)
plt.show()

# Optional: print a rubric-aligned table for review
print("\nRubric-aligned scoring table:\n")
print(df.reset_index()[[
    "Criteria", "Measure",
    "Option 1 Score (1–5)", "Option 1 Definition",
    "Option 2 Score (1–5)", "Option 2 Definition"
]].to_string(index=False))

