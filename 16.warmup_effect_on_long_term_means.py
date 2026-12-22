#!/usr/bin/env python3
"""
Effect of including the warm-up years (1958-1963) on the long-term mean
water yield of the 588 target catchments, for each recession-constant
configuration given on the command line (e.g., wyield2 = MRC-derived k,
wyield4 = fixed k = 0.5). Supports the statement in section 2.2.

Usage:
  python warmup_effect_on_long_term_means.py Target_Drainage_Areas.txt \
      wyield2_zonal_statistics_1958-2023.csv wyield4_zonal_statistics_1958-2023.csv
"""
import sys
import pandas as pd

targets, csvs = sys.argv[1], sys.argv[2:]
txt = open(targets).read()
ids = {int(x.strip().strip(',')) for x in txt.replace('[', ' ').replace(']', ' ').split() if x.strip().strip(',').isdigit()}

for csv in csvs:
    w = pd.read_csv(csv)
    w = w[w.station_no.isin(ids)]
    full = w.groupby('station_no').MEAN.mean()                     # 1958-2023
    late = w[w.YEAR >= 1964].groupby('station_no').MEAN.mean()     # 1964-2023
    d = 100 * (full - late) / late                                 # % change from including 1958-1963
    print(f'== {csv}')
    print(f'catchments: {len(d)}')
    print(f'median change: {d.median():.2f}%  | median absolute change: {d.abs().median():.2f}%')
    print(f'90th percentile of absolute change: {d.abs().quantile(0.9):.2f}%  | maximum: {d.abs().max():.2f}%')
    print(f'pooled mean water yield: {full.mean():.3f} (1958-2023) vs {late.mean():.3f} mm/month (1964-2023)')
