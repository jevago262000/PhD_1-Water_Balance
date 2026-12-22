#!/usr/bin/env python3
"""
Sensitivity of simulated water yield to the recession constant k:
MRC-derived k (fitted per catchment by master recession curve analysis)
versus a fixed k = 0.5, for the 588 CSS target catchments.

Revised version of 13-14.recession_constant_sensitivity_analysis.py:
  * analysis period is a parameter (default 1964-2023, i.e. without the
    six warm-up years 1958-1963 used in the model runs);
  * Level 1 uses long-term catchment means (mean monthly water yield over
    the period, mm/month), not annual means;
  * the band in panel (c) is the interquartile range across catchments of
    each catchment's mean difference in that calendar month;
  * a Northern Hemisphere-only seasonal curve is also reported
    (GRDC regions 4 = North America, 6 = Europe);
  * figure titles are descriptive only (no interpretation, no overall title),
    as required by AGU; interpretation belongs in the text.

Both configurations are model estimates; differences are divergence (RMSD),
not error.
"""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd
from scipy import stats
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec

ap = argparse.ArgumentParser()
ap.add_argument('--w2', required=True, help='water yield with MRC-derived k (CSV)')
ap.add_argument('--w4', required=True, help='water yield with fixed k = 0.5 (CSV)')
ap.add_argument('--targets', required=True, help='Target_Drainage_Areas.txt')
ap.add_argument('--start', type=int, default=1964)
ap.add_argument('--end', type=int, default=2023)
ap.add_argument('--out', default='.')
a = ap.parse_args()
OUT = Path(a.out); OUT.mkdir(parents=True, exist_ok=True)
TAG = f'{a.start}-{a.end}'

# ------------------------------------------------------------------ data
txt = Path(a.targets).read_text()
targets = sorted({int(x.strip().strip(',')) for x in txt.replace('[', ' ').replace(']', ' ').split()
                  if x.strip().strip(',').isdigit()})
w2 = pd.read_csv(a.w2)
w4 = pd.read_csv(a.w4)
keys = ['station_no', 'YEAR', 'MONTH']
m = (w2[w2.station_no.isin(targets)][keys + ['MEAN']]
     .merge(w4[w4.station_no.isin(targets)][keys + ['MEAN']], on=keys, suffixes=('_w2', '_w4')))
m = m[(m.YEAR >= a.start) & (m.YEAR <= a.end)].dropna()
m['diff'] = m.MEAN_w2 - m.MEAN_w4
n_cat = m.station_no.nunique()
print(f'targets in list: {len(targets)} | catchments with data: {n_cat} | catchment-months: {len(m):,} | period {TAG}')

# ------------------------------------------------------------------ per-catchment
g = m.groupby('station_no')
cb = pd.DataFrame({
    'mean_mrc_k': g.MEAN_w2.mean(),
    'mean_k05': g.MEAN_w4.mean(),
    'mean_diff': g['diff'].mean(),
    'abs_diff': g['diff'].apply(lambda s: s.abs().mean()),
    'rmsd': g['diff'].apply(lambda s: np.sqrt((s ** 2).mean())),
    'n_months': g.size(),
})
cb['rel_rmsd_pct'] = 100 * cb.rmsd / cb.mean_k05
cb['quartile'] = pd.qcut(cb.abs_diff, 4, labels=['Q1', 'Q2', 'Q3', 'Q4'])
cb['hemisphere'] = np.where(cb.index.astype(str).str[0].isin(['4', '6']), 'NH (North America, Europe)', 'other')

# seasonal: per-catchment mean difference per calendar month, then mean and IQR across catchments
clim = m.groupby(['station_no', 'MONTH'])['diff'].mean().unstack()
seas = pd.DataFrame({'mean': clim.mean(), 'q25': clim.quantile(0.25), 'q75': clim.quantile(0.75)})
nh = clim[clim.index.astype(str).str[0].isin(['4', '6'])]
seas_nh = pd.DataFrame({'mean': nh.mean(), 'q25': nh.quantile(0.25), 'q75': nh.quantile(0.75)})

# ------------------------------------------------------------------ tests
def cohens_dz(x, y):
    d = np.asarray(x) - np.asarray(y)
    return d.mean() / d.std(ddof=1)

B2, B4 = cb.mean_mrc_k.values, cb.mean_k05.values
t1, tp1 = stats.ttest_rel(B2, B4)
w1, wp1 = stats.wilcoxon(B2, B4)
ks1, ksp1 = stats.ks_2samp(B2, B4)
d1 = cohens_dz(B2, B4)
rp1 = stats.pearsonr(B2, B4)[0]
rs1 = stats.spearmanr(B2, B4)[0]
pb1 = 100 * (B2 - B4).sum() / B4.sum()
rmsd1 = np.sqrt(((B2 - B4) ** 2).mean())

V2, V4 = m.MEAN_w2.values, m.MEAN_w4.values
t2, tp2 = stats.ttest_rel(V2, V4)
w2s, wp2 = stats.wilcoxon(V2, V4)
d2 = cohens_dz(V2, V4)
pb2 = 100 * (V2 - V4).sum() / V4.sum()
rmsd2 = np.sqrt(((V2 - V4) ** 2).mean())
frac_equal = 100 * np.mean(np.isclose(V2, V4))

def eff(d):
    ad = abs(d)
    return 'negligible' if ad < 0.2 else 'small' if ad < 0.5 else 'medium' if ad < 0.8 else 'large'
def sig(p):
    return '*p* < 0.001' if p < 0.001 else '*p* < 0.01' if p < 0.01 else '*p* < 0.05' if p < 0.05 else 'not significant'

rows = [
 ('Long-term catchment means', 'Paired t test', t1, tp1, sig(tp1), n_cat),
 ('Long-term catchment means', 'Wilcoxon signed-rank test', w1, wp1, sig(wp1), n_cat),
 ('Long-term catchment means', 'Kolmogorov-Smirnov test', ks1, ksp1, sig(ksp1), n_cat),
 ('Long-term catchment means', "Cohen's d", d1, np.nan, eff(d1), n_cat),
 ('Long-term catchment means', 'Pearson r', rp1, np.nan, '', n_cat),
 ('Long-term catchment means', 'Spearman r', rs1, np.nan, '', n_cat),
 ('Long-term catchment means', 'PBIAS (%)', pb1, np.nan, '', n_cat),
 ('Long-term catchment means', 'RMSD (mm/month)', rmsd1, np.nan, '', n_cat),
 ('Monthly values pooled', 'Paired t test', t2, tp2, sig(tp2), len(m)),
 ('Monthly values pooled', 'Wilcoxon signed-rank test', w2s, wp2, sig(wp2), len(m)),
 ('Monthly values pooled', "Cohen's d", d2, np.nan, eff(d2), len(m)),
 ('Monthly values pooled', 'PBIAS (%)', pb2, np.nan, '', len(m)),
 ('Monthly values pooled', 'RMSD (mm/month)', rmsd2, np.nan, '', len(m)),
]
tab = pd.DataFrame(rows, columns=['level', 'test', 'statistic', 'p_value', 'significance_or_effect', 'n'])
tab.to_csv(OUT / f'TableS1_k_sensitivity_{TAG}.csv', index=False)
cb.to_csv(OUT / f'k_sensitivity_catchment_summary_{TAG}.csv')
seas.join(seas_nh, rsuffix='_NH').to_csv(OUT / f'k_sensitivity_seasonal_{TAG}.csv')

qmed = cb.groupby('quartile', observed=True).rmsd.median()
summary = {
    'period': TAG, 'n_catchments': n_cat, 'n_catchment_months': len(m),
    'mean_diff_catchment_means': (B2 - B4).mean(),
    't1': t1, 'p_t1': tp1, 'W1': w1, 'p_W1': wp1, 'D_ks': ks1, 'p_ks': ksp1, 'd1': d1,
    'pearson': rp1, 'spearman': rs1, 'pbias1': pb1, 'rmsd1': rmsd1,
    't2': t2, 'p_t2': tp2, 'W2': w2s, 'p_W2': wp2, 'd2': d2, 'pbias2': pb2, 'rmsd2': rmsd2,
    'pct_identical': frac_equal,
    'absdiff_mean': cb.abs_diff.mean(), 'absdiff_p25': cb.abs_diff.quantile(.25), 'absdiff_median': cb.abs_diff.median(),
    'absdiff_p75': cb.abs_diff.quantile(.75), 'absdiff_max': cb.abs_diff.max(), 'max_single_month_absdiff': m['diff'].abs().max(),
    'rmsd_median': cb.rmsd.median(), 'rel_rmsd_median_pct': cb.rel_rmsd_pct.median(),
    **{f'rmsd_median_{q}': v for q, v in qmed.items()},
    'n_per_quartile': cb.quartile.value_counts().to_dict(),
    'seas_max_month': int(seas['mean'].idxmax()), 'seas_max': seas['mean'].max(),
    'seas_min_month': int(seas['mean'].idxmin()), 'seas_min': seas['mean'].min(),
    'seas_positive_months': [int(i) for i in seas.index[seas['mean'] > 0]],
    'NH_n': len(nh), 'NH_max_month': int(seas_nh['mean'].idxmax()), 'NH_max': seas_nh['mean'].max(),
    'NH_min_month': int(seas_nh['mean'].idxmin()), 'NH_min': seas_nh['mean'].min(),
    'NH_positive_months': [int(i) for i in seas_nh.index[seas_nh['mean'] > 0]],
}
pd.Series(summary).to_json(OUT / f'k_sensitivity_summary_{TAG}.json', indent=1, default_handler=str)
for k, v in summary.items():
    print(f'{k:28s} {v}')

# ------------------------------------------------------------------ figure (AGU: no overall title, descriptive panel titles)
CMAP = 'viridis'
ABS = 'Mean monthly absolute difference, |Δ| (mm month⁻¹)'
fig = plt.figure(figsize=(14, 10))
gs = gridspec.GridSpec(2, 2, figure=fig, hspace=0.36, wspace=0.30)

ax = fig.add_subplot(gs[0, 0])
sc = ax.scatter(cb.mean_k05, cb.mean_mrc_k, c=cb.abs_diff, cmap=CMAP, s=25, alpha=0.75, edgecolors='none')
lo, hi = min(B2.min(), B4.min()), max(B2.max(), B4.max())
ax.plot([lo, hi], [lo, hi], 'k--', lw=1, label='1:1 line')
plt.colorbar(sc, ax=ax, pad=0.02).set_label(ABS, fontsize=9)
ax.set_xlabel('Mean water yield, k = 0.5 (mm month⁻¹)', fontsize=10)
ax.set_ylabel('Mean water yield, MRC-derived k (mm month⁻¹)', fontsize=10)
ax.set_title(f'(a) Long-term catchment-mean water yield\nn = {n_cat}; r = {rp1:.3f}; PBIAS = {pb1:.3f}%', fontsize=10)
ax.legend(fontsize=9, loc='lower right')

ax = fig.add_subplot(gs[0, 1])
sd = np.sort(cb.abs_diff.values)
ax.plot(sd, np.arange(1, len(sd) + 1) / len(sd) * 100, color='0.2', lw=2)
for pct in (25, 50, 75):
    clr = plt.get_cmap(CMAP)(pct / 100); val = np.percentile(sd, pct)
    ax.axvline(val, color=clr, lw=1.4, ls='--', label=f'P{pct} = {val:.2f} mm month⁻¹')
    ax.axhline(pct, color=clr, lw=0.6, ls=':')
ax.set_xlabel(ABS, fontsize=10); ax.set_ylabel('Cumulative percentage of catchments (%)', fontsize=10)
ax.set_title(f'(b) Per-catchment mean monthly absolute difference\nmean = {sd.mean():.2f}; median = {np.median(sd):.2f}; '
             f'maximum = {sd.max():.2f} mm month⁻¹', fontsize=10)
ax.legend(fontsize=9); ax.grid(alpha=0.25); ax.set_ylim(0, 100)

ax = fig.add_subplot(gs[1, 0])
mo = np.arange(1, 13)
ax.fill_between(mo, seas.q25, seas.q75, color='#1E88E5', alpha=0.18, label='IQR across catchments')
ax.plot(mo, seas['mean'], color='#1E88E5', lw=2, marker='o', ms=5, label=f'Mean, all catchments (n = {n_cat})')
ax.plot(mo, seas_nh['mean'], color='0.3', lw=1.4, ls='--', marker='s', ms=3.5,
        label=f'Mean, North America and Europe (n = {len(nh)})')
ax.axhline(0, color='black', lw=1.0, ls=':')
ax.set_xticks(mo); ax.set_xticklabels(list('JFMAMJJASOND'), fontsize=9)
ax.set_xlabel('Calendar month', fontsize=10)
ax.set_ylabel('Δ water yield, MRC-derived k − k = 0.5 (mm month⁻¹)', fontsize=10)
ax.set_title('(c) Mean difference in water yield by calendar month', fontsize=10)
ax.legend(fontsize=8.5, loc='lower center'); ax.grid(alpha=0.25)

ax = fig.add_subplot(gs[1, 1])
ql = ['Q1', 'Q2', 'Q3', 'Q4']
qc = plt.get_cmap(CMAP)([0.125, 0.375, 0.625, 0.875])
data = [cb.loc[cb.quartile == q, 'rmsd'].values for q in ql]
bp = ax.boxplot(data, positions=[1, 2, 3, 4], widths=0.55, patch_artist=True,
                medianprops=dict(color='black', lw=1.5), flierprops=dict(marker='o', ms=2.5, alpha=0.35))
for p, c in zip(bp['boxes'], qc):
    p.set_facecolor((*c[:3], 0.6))
ax.set_ylim(0, cb.rmsd.max() * 1.18); ax.set_xlim(0.5, 4.85)
tr = ax.get_xaxis_transform()
labels = []
for i, q in enumerate(ql):
    v = cb.loc[cb.quartile == q]
    ax.text(i + 1, 0.97, f'n = {len(v)}', transform=tr, ha='center', va='top', fontsize=8, color='gray')
    ax.text(i + 1, v.rmsd.median(), f'{v.rmsd.median():.2f}', ha='center', va='bottom', fontsize=7.5,
            bbox=dict(boxstyle='round,pad=0.15', fc='white', ec='none', alpha=0.75))
    labels.append(f'{q}\n[{v.abs_diff.min():.2f}–{v.abs_diff.max():.2f}]')
ax.set_xticks([1, 2, 3, 4]); ax.set_xticklabels(labels, fontsize=8.5)
ax.set_xlabel('Quartile of ' + ABS[0].lower() + ABS[1:], fontsize=10)
ax.set_ylabel('Per-catchment monthly RMSD (mm month⁻¹)', fontsize=10)
ax.set_title(f'(d) Per-catchment monthly RMSD by quartile of |Δ|\nmedian RMSD = {cb.rmsd.median():.2f} mm month⁻¹ '
             f'({cb.rel_rmsd_pct.median():.1f}% of mean water yield)', fontsize=10)
ax.grid(alpha=0.25, axis='y')

for ext in ('png', 'pdf'):
    plt.savefig(OUT / f'FigS3_k_sensitivity_{TAG}.{ext}', dpi=300, bbox_inches='tight', facecolor='white')
print('figure written')
