import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import numpy as np
import math
from matplotlib.patches import Patch
import matplotlib as mpl

# --- Global font size 12 ---
mpl.rcParams['font.size'] = 12
mpl.rcParams['axes.titlesize'] = 12
mpl.rcParams['axes.labelsize'] = 12
mpl.rcParams['xtick.labelsize'] = 12
mpl.rcParams['ytick.labelsize'] = 12
mpl.rcParams['legend.fontsize'] = 12

# --- Config ---
AUTO_SEVERITY = True              # compute severity = Impact * (6 - Likelihood)
ANNOTATE_SEVERITY = False         # set True to show numeric severity (1..25) inside cells
SAVE_NAME = 'likelihood_impact_assessment_green_to_red.png'

# --- Data --- (Impact & Likelihood are 1..5; Likelihood=1=Almost Certain, 5=Rare)
data = [
    {"Option": "Option 1&2", "Risk ID": "R01", "Risk": "Centralising onboarding requires deep domain understanding", "Impact": 4, "Likelihood": 3, "Score": 12},
    {"Option": "Option 1&2", "Risk ID": "R02", "Risk": "Technology complexities / undocumented interdependencies", "Impact": 4, "Likelihood": 4, "Score": 16},
    {"Option": "Option 1&2", "Risk ID": "R03", "Risk": "Intuition limitations with nested data structures", "Impact": 4, "Likelihood": 3, "Score": 9},
    {"Option": "Option 1&2", "Risk ID": "R04", "Risk": "Changes to D365 F&O may cause regressions", "Impact": 4, "Likelihood": 3, "Score": 12},
    {"Option": "Option 1&2", "Risk ID": "R05", "Risk": "Intuition v2 deduplication updates may be required", "Impact": 3, "Likelihood": 3, "Score": 9},
    {"Option": "Option 1&2", "Risk ID": "R06", "Risk": "High implementation complexity within timeframe", "Impact": 4, "Likelihood": 4, "Score": 16},
    {"Option": "Option 1&2", "Risk ID": "R07", "Risk": "Reputational damage from privacy/cyber issues", "Impact": 4, "Likelihood": 3, "Score": 12},
    {"Option": "Option 1&2", "Risk ID": "R08", "Risk": "Increased operational costs during transition", "Impact": 2, "Likelihood": 4, "Score": 8},
    {"Option": "Option 1&2", "Risk ID": "R09", "Risk": "Customer Master Data strategy sign-off delays", "Impact": 4, "Likelihood": 3, "Score": 12},
    {"Option": "Option 1&2", "Risk ID": "R10", "Risk": "Vendor dependency (DOL, Optimizely, Ingenuous)", "Impact": 4, "Likelihood": 4, "Score": 16},
    {"Option": "Option 1&2", "Risk ID": "R11", "Risk": "Lack of centralised documentation platform", "Impact": 3, "Likelihood": 3, "Score": 9},
    {"Option": "Option 1&2", "Risk ID": "R12", "Risk": "Obtain high level Requirement Signoff within the agreed timeframe ", "Impact": 4, "Likelihood": 4, "Score": 16},
    {"Option": "Option 1&2", "Risk ID": "R13", "Risk": "Phased go-live may cause inconsistent onboarding process due to shared data between some of the associated systems", "Impact": 2, "Likelihood": 4, "Score": 8},
   # {"Option": "Option 1&2", "Risk ID": "R14", "Risk": "Lack of support from Gold Republic with any possible impact on existing integration", "Impact": 4, "Likelihood": 1, "Score": 4},
   {"Option": "Option 1&2", "Risk ID": "R15", "Risk": "Data consistency issues could arise due to allowing of DOL onboarding", "Impact": 4, "Likelihood": 3, "Score": 12},
]
df = pd.DataFrame(data)

# --- Severity calculation (1..25) ---
# With Likelihood ordered 1=Almost Certain → 5=Rare, severity = Impact * (6 - Likelihood)
if AUTO_SEVERITY:
    df['Severity'] = df['Impact'] * (6 - df['Likelihood'])
else:
    # Alternative (classic product if Likelihood 1=Rare → 5=Almost Certain):
    # df['Severity'] = df['Impact'] * df['Likelihood']
    # Or use provided Score
    # df['Severity'] = df['Score']
    raise ValueError("AUTO_SEVERITY=False but no alternate severity rule set.")

# Numeric scales: 1..5
impact_levels = [1, 2, 3, 4, 5]
likelihood_levels = [1, 2, 3, 4, 5]

# Descriptive labels aligned to numeric order (1..5)
likelihood_labels = ["Almost\nCertain", "Likely", "Possible", "Unlikely", "Rare"]
impact_labels = ["Insignificant", "Minor", "Moderate", "Major", "Severe"]

# Pivot aggregated severity by (Impact, Likelihood) — mean if multiple risks share a cell
pivot_severity = (
    df.groupby(['Impact', 'Likelihood'])['Severity']
      .mean()
      .unstack('Likelihood')
      .reindex(index=impact_levels, columns=likelihood_levels)
)

# --- Map severity (1..25) to assessment (1..5) using explicit ranges ---
# Bins: 1: (1–5), 2: (6–10), 3: (11–15), 4: (16–20), 5: (21–25)
sev = pivot_severity.values.astype(float)
assessment = np.ceil(sev / 5.0)
assessment = np.clip(assessment, 1, 5)
assessment_df = pd.DataFrame(assessment, index=impact_levels, columns=likelihood_levels)

sns.set(style='whitegrid')
fig, ax = plt.subplots(figsize=(11, 8))

hm = sns.heatmap(
    assessment_df,
    ax=ax,
    cmap='RdYlGn_r',     # GREEN -> RED (low -> high); darkest red = highest assessment
    vmin=1, vmax=5,
    linewidths=0.5, linecolor='white',
    cbar_kws={'label': 'Assessment (1–5): Severity', 'pad': 0.15},
    annot=False
)

# --- Primary axes: numeric levels ---
ax.set_xlabel('Likelihood (1–5)', fontsize=15, fontweight='bold')
ax.set_ylabel('Impact (1–5)', fontsize=15, fontweight='bold')
ax.set_title('Likelihood vs Impact Assessment', fontsize=16, fontweight='bold')

# Center numeric ticks on cells
ax.set_xticks(np.arange(5) + 0.5)
ax.set_xticklabels([str(x) for x in likelihood_levels], fontweight='bold', fontsize=15)
ax.set_yticks(np.arange(5) + 0.5)
ax.set_yticklabels([str(x) for x in impact_levels], fontweight='bold', fontsize=15)

# --- Secondary axes: descriptive labels ---
ax_top = ax.secondary_xaxis('top', functions=(lambda x: x, lambda x: x))
ax_top.set_xticks(np.arange(5) + 0.5)
ax_top.set_xticklabels(likelihood_labels, fontweight='bold', fontsize=15)
ax_top.spines['top'].set_visible(False)

ax_right = ax.secondary_yaxis('right', functions=(lambda y: y, lambda y: y))
ax_right.set_yticks(np.arange(5) + 0.5)
ax_right.set_yticklabels(impact_labels, fontweight='bold', fontsize=15)
ax_right.spines['right'].set_visible(False)

# --- Colorbar: show 1–5 with severity ranges in the tick labels ---
cbar = hm.collections[0].colorbar
cbar.set_ticks([1, 2, 3, 4, 5])
range_labels = [
    "1 (1–5)",
    "2 (6–10)",
    "3 (11–15)",
    "4 (16–20)",
    "5 (21–25)"
]
cbar.ax.set_yticklabels(range_labels)
cbar.set_label('Assessment (1–5): Severity', fontsize=15, fontweight='bold', labelpad=18)
for lab in cbar.ax.get_yticklabels():
    lab.set_fontweight('bold')
    lab.set_fontsize(12)

# --- (Optional) annotate numeric severity inside each cell ---
if ANNOTATE_SEVERITY:
    for i, impact in enumerate(impact_levels):
        for j, likelihood in enumerate(likelihood_levels):
            val = pivot_severity.loc[impact, likelihood]
            if pd.notna(val):
                ax.text(
                    j + 0.5, i + 0.5,
                    f"{int(val):d}",            # severity (1..25)
                    ha='center', va='center',
                    fontsize=10, fontweight='bold', color='black',
                    bbox=dict(boxstyle='round,pad=0.18', fc='white', ec='none', alpha=0.75)
                )

# --- Risk IDs inside cells using a mini-grid ---
option_edge = {"Option 1&2": "#2C7BE5", "Option 2": "#2C7BE5"}
for (impact, likelihood), group in df.groupby(['Impact', 'Likelihood']):
    ids = list(group['Risk ID'])
    opts = list(group['Option'])
    k = len(ids)

    grid_cols = min(4, max(1, math.ceil(math.sqrt(k))))
    grid_rows = math.ceil(k / grid_cols)

    # Convert 1-based to 0-based indices for placement
    col = likelihood - 1
    row = impact - 1

    # Inner margins within each heatmap cell
    x0, x1 = col + 0.05, col + 0.95
    y0, y1 = row + 0.05, row + 0.95
    cell_w = (x1 - x0) / grid_cols
    cell_h = (y1 - y0) / grid_rows

    fs = 12
    for idx, (rid, opt) in enumerate(zip(ids, opts)):
        r = idx // grid_cols
        c = idx % grid_cols
        cx = x0 + c * cell_w + cell_w / 2.0
        cy = y0 + r * cell_h + cell_h / 2.0
        ax.text(
            cx, cy, rid,
            ha='center', va='center',
            fontsize=fs, fontweight='bold', color='black',
            bbox=dict(boxstyle='round,pad=0.2', fc='white',
                      ec=option_edge.get(opt, '#444'), lw=0.7, alpha=0.9)
        )

# --- Legend (top-right, outside the plot) ---
legend_handles = [
    Patch(facecolor='white', edgecolor=option_edge['Option 1&2'], label='Risks'),
]
leg = ax.legend(
    handles=legend_handles,
    loc='upper right',
    bbox_to_anchor=(1.18, 1.18),
    frameon=True,
    ncol=1,
    borderaxespad=0.0
)
for text in leg.get_texts():
    text.set_fontweight('bold'); text.set_fontsize(12)

# Layout
plt.tight_layout()
# If anything gets clipped due to colorbar/legend, add a touch more space:
# plt.subplots_adjust(right=0.88, top=0.90)

plt.savefig(SAVE_NAME, dpi=220)
plt.show()
