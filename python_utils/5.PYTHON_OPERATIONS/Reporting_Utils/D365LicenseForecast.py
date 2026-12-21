import matplotlib
matplotlib.use('MacOSX') 
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

# ── data ──────────────────────────────────────────────────────────
items = [
    ('SCM FSA Renewal (87)',           280140, 'FO'),
    ('Operations Activity (215)',      187050, 'FO'),
    ('Finance FSA Renewal (54)',       156600, 'FO'),
    ('Operations Sandbox T2 (4)',      100000, 'FO'),
    ('Finance Sub (6)',                 31200, 'FO'),
    ('Commerce Attach (36)',            31320, 'FO'),
    ('Power Apps Per App (218)',        13080, 'CE'),
    ('SCM Attach (20)',                  8800, 'FO'),
    ('Sales Sub (29)',                  52200, 'CE'),
    ('eInvoicing Sub (2)',               4400, 'FO'),
    ('Order Lines Add-on',              3500,  'FO'),
    ('Customer Insights Journeys (5)',  80000, 'CE'),
    ('CI Attach (1)',                    7500, 'CE'),
    ('Project Ops Attach (13)',          5720, 'CE'),
    ('Operations Device (3)',            5250, 'FO'),
    ('Team Members (30)',                3300, 'CE'),
    ('Dataverse Log Capacity',           500,  'CE'),
    ('HR Attach (1)',                     440,  'FO'),
    ('Power BI Pro (2)',                 1320, 'CE'),
    ('Power Automate Premium',           200,  'CE'),
    ('CE Storage',                      4800, 'CE'),
    ('F&O Storage',                     9600, 'FO'),
]
items.sort(key=lambda x: x[1], reverse=True)

labels  = [x[0] for x in items]
values  = [x[1] for x in items]
systems = [x[2] for x in items]

COLOR_CE = '#4DB8C8'
COLOR_FO = '#2ECC9A'
BG_DARK  = '#1E1E1E'
BG_KPI   = '#2A2A2A'

total_ce  = sum(v for _, v, s in items if s == 'CE')
total_fo  = sum(v for _, v, s in items if s == 'FO')
total_all = total_ce + total_fo

n = len(items)
bar_h = 0.52

# ── figure layout ─────────────────────────────────────────────────
fig_h = max(11, n * 0.45 + 2.8)
fig = plt.figure(figsize=(13, fig_h), facecolor=BG_DARK)

# proportional axes
kpi_frac = 0.12
leg_frac = 0.04
gap      = 0.01
chart_frac = 1.0 - kpi_frac - leg_frac - gap * 3

kpi_bottom   = 1.0 - kpi_frac - gap
leg_bottom   = kpi_bottom - leg_frac - gap
chart_bottom = gap

kpi_ax   = fig.add_axes([0.0,  kpi_bottom,   1.0, kpi_frac])
leg_ax   = fig.add_axes([0.0,  leg_bottom,   1.0, leg_frac])
chart_ax = fig.add_axes([0.01, chart_bottom, 0.99, chart_frac])

for ax in [kpi_ax, leg_ax, chart_ax]:
    ax.set_facecolor(BG_DARK)
    ax.axis('off')

# ── KPI tiles ─────────────────────────────────────────────────────
tile_w   = 0.315
tile_gap = 0.025
kpi_defs = [
    (0.01,                           'Total D365 annual', f'${total_all:,.0f}'),
    (0.01 + tile_w + tile_gap,       'D365 CE annual',    f'${total_ce:,.0f}'),
    (0.01 + (tile_w + tile_gap) * 2, 'D365 F&O annual',   f'${total_fo:,.0f}'),
]
for x, lbl, val in kpi_defs:
    rect = mpatches.FancyBboxPatch(
        (x, 0.05), tile_w, 0.90,
        boxstyle='square,pad=0', linewidth=0, facecolor=BG_KPI,
        transform=kpi_ax.transAxes, clip_on=False)
    kpi_ax.add_patch(rect)
    kpi_ax.text(x + 0.012, 0.72, lbl,
                transform=kpi_ax.transAxes,
                color='#999999', fontsize=9.5, va='center')
    kpi_ax.text(x + 0.012, 0.28, val,
                transform=kpi_ax.transAxes,
                color='white', fontsize=18, fontweight='bold', va='center')

# ── legend ────────────────────────────────────────────────────────
for lx, color, lbl in [
    (0.01, COLOR_CE, 'D365 CE'),
    (0.12, COLOR_FO, 'D365 F&O'),
]:
    sq = mpatches.Rectangle((lx, 0.2), 0.012, 0.6,
                              facecolor=color,
                              transform=leg_ax.transAxes, clip_on=False)
    leg_ax.add_patch(sq)
    leg_ax.text(lx + 0.016, 0.5, lbl,
                transform=leg_ax.transAxes,
                color='#CCCCCC', fontsize=9.5, va='center')

# ── chart ─────────────────────────────────────────────────────────
y_pos      = np.arange(n)
bar_colors = [COLOR_CE if s == 'CE' else COLOR_FO for s in systems]

chart_ax.barh(y_pos, values, height=bar_h,
               color=bar_colors, align='center', zorder=3)

chart_ax.set_yticks(y_pos)
chart_ax.set_yticklabels(labels, color='#CCCCCC', fontsize=9.5, ha='right')
chart_ax.invert_yaxis()

chart_ax.set_xlim(0, 300000)
chart_ax.set_xticks([0, 50000, 100000, 150000, 200000, 250000, 300000])
chart_ax.set_xticklabels(
    ['$0', '$50K', '$100K', '$150K', '$200K', '$250K', '$300K'],
    color='#888888', fontsize=9)
chart_ax.tick_params(axis='both', which='both', length=0)
chart_ax.xaxis.grid(True, color='#2E2E2E', linewidth=0.9, zorder=0)
chart_ax.set_axisbelow(True)
chart_ax.set_facecolor(BG_DARK)
for spine in chart_ax.spines.values():
    spine.set_visible(False)
chart_ax.yaxis.set_tick_params(pad=6)

plt.show()