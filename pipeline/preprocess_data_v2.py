"""
Phase 2 Data Pre-Processing Pipeline — v2 (Native Multi-TF)
=============================================================
Reads EURUSD 1m CSV, aggregates to 5m/15m, then runs ALL detection algorithms
NATIVELY on each timeframe's bar arrays independently.

Key changes from v1:
  - FVG, swing, displacement, OB detection runs on 1m, 5m, AND 15m bars
  - A "genuine 5m FVG" means the gap exists across 3 consecutive 5m candles
  - ALL timestamps exported in NY time (UTC-5 for Jan 2024 = EST, no DST)
  - Session boundary timestamps exported for chart markers
"""

import json
import csv
from datetime import datetime, timedelta, timezone
from collections import defaultdict
import math
import os

# ─── Config ───────────────────────────────────────────────────
# Paths relative to repo root (run from pipeline/ directory)
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
CSV_PATH = os.path.join(REPO_ROOT, "data", "eurusd_1m_2024-01-07_to_2024-01-12.csv")
OUTPUT_DIR = os.path.join(REPO_ROOT, "site")

# Timezone: NY = UTC-5 in January (EST, no DST)
NY_OFFSET = timedelta(hours=-5)
NY_TZ = timezone(NY_OFFSET)

# Forex day boundary: 17:00 NY
FOREX_DAY_HOUR_NY = 17

# Session times in NY
# Asia: 19:00-00:00 NY
# LOKZ: 02:00-05:00 NY
# NYOKZ: 07:00-10:00 NY
SESSIONS_NY = {
    'asia':  (19, 24),  # 19:00-00:00 (24 = midnight)
    'lokz':  (2, 5),    # 02:00-05:00
    'nyokz': (7, 10),   # 07:00-10:00
}

# NY reversal windows (NY time)
NY_WINDOW_A_NY = (8, 9)    # 08:00-09:00 NY
NY_WINDOW_B_NY = (10, 11)  # 10:00-11:00 NY

PIP = 0.0001

# Sweep values from the brief
FVG_THRESHOLDS = [0.5, 1.0, 1.5, 2.0, 2.5, 3.0]  # pips (for 1m)
FVG_THRESHOLDS_5M = [1.0, 2.0, 3.0, 4.0, 5.0, 7.0, 10.0]  # pips (for 5m — bigger gaps expected)
FVG_THRESHOLDS_15M = [2.0, 3.0, 5.0, 7.0, 10.0, 15.0]  # pips (for 15m)

SWING_HEIGHT_THRESHOLDS = [1.0, 1.5, 2.0, 2.5, 3.0, 4.0]  # pips (for 1m)
SWING_HEIGHT_THRESHOLDS_5M = [2.0, 3.0, 5.0, 7.0, 10.0, 15.0]  # pips (for 5m)
SWING_HEIGHT_THRESHOLDS_15M = [3.0, 5.0, 7.0, 10.0, 15.0, 20.0]  # pips (for 15m)

EQUAL_HL_TOLERANCES = [0.5, 1.0, 1.5, 2.0, 2.5]  # pips (1m)
EQUAL_HL_TOLERANCES_5M = [1.0, 2.0, 3.0, 4.0, 5.0]  # pips (5m)
EQUAL_HL_TOLERANCES_15M = [2.0, 3.0, 5.0, 7.0, 10.0]  # pips (15m)

ASIA_THRESHOLDS = [12, 15, 18, 20, 25, 30]  # pips (session-level, TF-independent)

DISP_ATR_MULTS = [1.0, 1.25, 1.5, 2.0]
DISP_BODY_RATIOS = [0.55, 0.60, 0.65, 0.70]
OB_STALENESS_BARS = [5, 10, 15, 20, 30]

SWING_N = 5
SWING_STRENGTH_CAP = 20

TF_CONFIG = {
    '1m':  {'minutes': 1,  'fvg_thresh': FVG_THRESHOLDS,      'swing_height_thresh': SWING_HEIGHT_THRESHOLDS,      'equal_tol': EQUAL_HL_TOLERANCES},
    '5m':  {'minutes': 5,  'fvg_thresh': FVG_THRESHOLDS_5M,   'swing_height_thresh': SWING_HEIGHT_THRESHOLDS_5M,   'equal_tol': EQUAL_HL_TOLERANCES_5M},
    '15m': {'minutes': 15, 'fvg_thresh': FVG_THRESHOLDS_15M,  'swing_height_thresh': SWING_HEIGHT_THRESHOLDS_15M,  'equal_tol': EQUAL_HL_TOLERANCES_15M},
}


# ─── Utility: UTC datetime → NY time string ─────────────────
def utc_to_ny_str(dt_utc):
    """Convert a UTC datetime to NY time ISO string."""
    dt_ny = dt_utc + NY_OFFSET
    return dt_ny.strftime('%Y-%m-%dT%H:%M:%S')

def utc_to_ny_dt(dt_utc):
    """Convert a UTC datetime to NY datetime (naive, for calculations)."""
    return dt_utc + NY_OFFSET


# ─── Load Data ────────────────────────────────────────────────
def load_csv(path):
    """Load 1m OHLC CSV, return list of bar dicts with both UTC and NY datetimes."""
    bars = []
    with open(path, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            ts = row.get('timestamp') or row.get('time') or row.get('datetime') or row.get('date')
            bar = {
                'time_utc': ts,
                'open': float(row['open']),
                'high': float(row['high']),
                'low': float(row['low']),
                'close': float(row['close']),
            }
            # Parse timestamp (UTC)
            for fmt in ['%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S', '%Y-%m-%d %H:%M',
                        '%Y-%m-%dT%H:%M:%SZ', '%Y-%m-%dT%H:%M:%S+00:00']:
                try:
                    bar['dt_utc'] = datetime.strptime(ts, fmt)
                    break
                except (ValueError, TypeError):
                    continue
            if 'dt_utc' not in bar:
                raise ValueError(f"Cannot parse timestamp: {ts}")
            
            # Compute NY time
            bar['dt_ny'] = utc_to_ny_dt(bar['dt_utc'])
            bar['time'] = utc_to_ny_str(bar['dt_utc'])  # This is the primary timestamp now
            bars.append(bar)
    bars.sort(key=lambda b: b['dt_utc'])
    return bars


# ─── Forex Day Assignment (based on NY time) ─────────────────
def assign_forex_day(bars):
    """Assign each bar to a forex trading day (17:00 NY boundary)."""
    for bar in bars:
        dt_ny = bar['dt_ny']
        if dt_ny.hour >= FOREX_DAY_HOUR_NY:
            # After 17:00 NY = belongs to NEXT calendar day's forex day
            forex_date = (dt_ny + timedelta(days=1)).strftime('%Y-%m-%d')
        else:
            forex_date = dt_ny.strftime('%Y-%m-%d')
        bar['forex_day'] = forex_date
    return bars


# ─── Session Assignment (based on NY time) ────────────────────
def assign_session(bars):
    """Assign session label to each bar based on NY time."""
    for bar in bars:
        h = bar['dt_ny'].hour
        session = 'other'
        for name, (start, end) in SESSIONS_NY.items():
            if name == 'asia':
                # Asia: 19:00-00:00 NY (hour 19,20,21,22,23)
                if h >= 19:
                    session = 'asia'
                    break
            else:
                if start <= h < end:
                    session = name
                    break
        bar['session'] = session
        
        # NY reversal windows
        bar['ny_window_a'] = NY_WINDOW_A_NY[0] <= h < NY_WINDOW_A_NY[1]
        bar['ny_window_b'] = NY_WINDOW_B_NY[0] <= h < NY_WINDOW_B_NY[1]
    return bars


# ─── Timeframe Aggregation ────────────────────────────────────
def aggregate_bars(bars, period_minutes):
    """Aggregate 1m bars to Nm candles. Groups by floor(minute / period) in NY time."""
    if period_minutes == 1:
        return bars
    
    groups = defaultdict(list)
    for bar in bars:
        dt_ny = bar['dt_ny']
        # Floor to period boundary using NY time
        total_min = dt_ny.hour * 60 + dt_ny.minute
        group_min = (total_min // period_minutes) * period_minutes
        # Construct group key from NY date + floored time
        group_h = group_min // 60
        group_m = group_min % 60
        key = dt_ny.strftime('%Y-%m-%d') + f'T{group_h:02d}:{group_m:02d}:00'
        groups[key].append(bar)
    
    agg_bars = []
    for key in sorted(groups.keys()):
        group = groups[key]
        # Parse the NY group key back into a datetime for calculations
        dt_ny = datetime.strptime(key, '%Y-%m-%dT%H:%M:%S')
        dt_utc = dt_ny - NY_OFFSET  # reverse for UTC
        
        agg = {
            'time': key,  # NY time string
            'time_utc': dt_utc.strftime('%Y-%m-%dT%H:%M:%S'),
            'dt_utc': dt_utc,
            'dt_ny': dt_ny,
            'open': group[0]['open'],
            'high': max(b['high'] for b in group),
            'low': min(b['low'] for b in group),
            'close': group[-1]['close'],
            'forex_day': group[0]['forex_day'],
            'session': group[0]['session'],
            'ny_window_a': any(b.get('ny_window_a', False) for b in group),
            'ny_window_b': any(b.get('ny_window_b', False) for b in group),
            'bar_count': len(group),
        }
        agg_bars.append(agg)
    
    return agg_bars


# ─── ATR Calculation ──────────────────────────────────────────
def compute_atr(bars, period=14):
    """Compute ATR(period) for each bar. Returns list of ATR values aligned to bars."""
    atrs = [None] * len(bars)
    trs = []
    
    for i, bar in enumerate(bars):
        if i == 0:
            tr = bar['high'] - bar['low']
        else:
            prev_close = bars[i-1]['close']
            tr = max(
                bar['high'] - bar['low'],
                abs(bar['high'] - prev_close),
                abs(bar['low'] - prev_close)
            )
        trs.append(tr)
        
        if i >= period - 1:
            if i == period - 1:
                atrs[i] = sum(trs[:period]) / period
            else:
                atrs[i] = (atrs[i-1] * (period - 1) + tr) / period
    
    return atrs


# ─── FVG Detection (runs on ANY TF bars natively) ─────────────
def detect_fvgs(bars, atrs, tf_label='1m'):
    """
    Detect FVGs natively on the given bar array.
    A genuine 5m FVG = gap exists across 3 consecutive 5m candles.
    
    Candle A = bars[i-2], B = bars[i-1], C = bars[i]
    Bullish FVG: low[C] > high[A]
    Bearish FVG: high[C] < low[A]
    """
    fvgs = []
    vis = []
    
    for i in range(2, len(bars)):
        a, b, c = bars[i-2], bars[i-1], bars[i]
        
        # ── Bullish FVG ──
        gap_bull = (c['low'] - a['high']) / PIP
        if gap_bull > 0:
            fvg = {
                'type': 'bullish',
                'bar_index': i,
                'anchor_time': a['time'],
                'detect_time': c['time'],
                'top': c['low'],
                'bottom': a['high'],
                'gap_pips': round(gap_bull, 2),
                'ce': (c['low'] + a['high']) / 2,
                'forex_day': c['forex_day'],
                'session': c['session'],
                'tf': tf_label,
            }
            fvgs.append(fvg)
        
        # ── Bearish FVG ──
        gap_bear = (a['low'] - c['high']) / PIP
        if gap_bear > 0:
            fvg = {
                'type': 'bearish',
                'bar_index': i,
                'anchor_time': a['time'],
                'detect_time': c['time'],
                'top': a['low'],
                'bottom': c['high'],
                'gap_pips': round(gap_bear, 2),
                'ce': (a['low'] + c['high']) / 2,
                'forex_day': c['forex_day'],
                'session': c['session'],
                'tf': tf_label,
            }
            fvgs.append(fvg)
        
        # ── VI (body-to-body) for confluence ──
        a_body_top = max(a['open'], a['close'])
        a_body_bot = min(a['open'], a['close'])
        c_body_top = max(c['open'], c['close'])
        c_body_bot = min(c['open'], c['close'])
        
        vi_bull_gap = (c_body_bot - a_body_top) / PIP
        if vi_bull_gap > 0:
            vis.append({'bar_index': i, 'type': 'bullish'})
        
        vi_bear_gap = (a_body_bot - c_body_top) / PIP
        if vi_bear_gap > 0:
            vis.append({'bar_index': i, 'type': 'bearish'})
    
    # Mark VI confluence
    vi_set = set((vi['bar_index'], vi['type']) for vi in vis)
    for fvg in fvgs:
        fvg['vi_confluent'] = (fvg['bar_index'], fvg['type']) in vi_set
    
    # Track invalidation events
    for fvg in fvgs:
        fvg['ce_touched_bar'] = None
        fvg['boundary_closed_bar'] = None
        fvg['ce_touched_time'] = None
        fvg['boundary_closed_time'] = None
        
        # Look ahead window scaled by TF (fewer bars on higher TF)
        look_ahead = 500 if tf_label == '1m' else 200 if tf_label == '5m' else 100
        start_idx = fvg['bar_index'] + 1
        for j in range(start_idx, min(start_idx + look_ahead, len(bars))):
            bar = bars[j]
            
            if fvg['type'] == 'bullish':
                if fvg['ce_touched_bar'] is None and bar['low'] <= fvg['ce']:
                    fvg['ce_touched_bar'] = j
                    fvg['ce_touched_time'] = bar['time']
                if fvg['boundary_closed_bar'] is None and bar['close'] < fvg['bottom']:
                    fvg['boundary_closed_bar'] = j
                    fvg['boundary_closed_time'] = bar['time']
            else:
                if fvg['ce_touched_bar'] is None and bar['high'] >= fvg['ce']:
                    fvg['ce_touched_bar'] = j
                    fvg['ce_touched_time'] = bar['time']
                if fvg['boundary_closed_bar'] is None and bar['close'] > fvg['top']:
                    fvg['boundary_closed_bar'] = j
                    fvg['boundary_closed_time'] = bar['time']
            
            if fvg['ce_touched_bar'] is not None and fvg['boundary_closed_bar'] is not None:
                break
    
    return fvgs


# ─── Swing Point Detection (runs on ANY TF bars natively) ─────
def detect_swings(bars, n=5, tf_label='1m'):
    """Detect swing highs/lows using N-bar fractal natively on given bars."""
    swings = []
    
    for i in range(n, len(bars) - n):
        # ── Swing High ──
        is_sh = True
        for j in range(i - n, i):
            if bars[i]['high'] < bars[j]['high']:
                is_sh = False
                break
        if is_sh:
            for j in range(i + 1, i + n + 1):
                if bars[i]['high'] <= bars[j]['high']:
                    is_sh = False
                    break
        
        if is_sh:
            strength = 0
            for k in range(i + n + 1, min(i + n + 1 + SWING_STRENGTH_CAP, len(bars))):
                if bars[k]['high'] > bars[i]['high']:
                    break
                strength += 1
            
            swings.append({
                'type': 'high',
                'bar_index': i,
                'time': bars[i]['time'],
                'price': bars[i]['high'],
                'strength': strength,
                'forex_day': bars[i]['forex_day'],
                'session': bars[i]['session'],
                'tf': tf_label,
            })
        
        # ── Swing Low ──
        is_sl = True
        for j in range(i - n, i):
            if bars[i]['low'] > bars[j]['low']:
                is_sl = False
                break
        if is_sl:
            for j in range(i + 1, i + n + 1):
                if bars[i]['low'] >= bars[j]['low']:
                    is_sl = False
                    break
        
        if is_sl:
            strength = 0
            for k in range(i + n + 1, min(i + n + 1 + SWING_STRENGTH_CAP, len(bars))):
                if bars[k]['low'] < bars[i]['low']:
                    break
                strength += 1
            
            swings.append({
                'type': 'low',
                'bar_index': i,
                'time': bars[i]['time'],
                'price': bars[i]['low'],
                'strength': strength,
                'forex_day': bars[i]['forex_day'],
                'session': bars[i]['session'],
                'tf': tf_label,
            })
    
    return swings


def compute_swing_height(swings):
    """Compute height (pip distance from nearest opposite swing)."""
    sorted_swings = sorted(swings, key=lambda s: s['bar_index'])
    
    for i, swing in enumerate(sorted_swings):
        min_dist = float('inf')
        for j in range(i - 1, max(i - 50, -1), -1):
            other = sorted_swings[j]
            if other['type'] != swing['type']:
                dist = abs(swing['price'] - other['price']) / PIP
                min_dist = min(min_dist, dist)
                break
        swing['height_pips'] = round(min_dist, 2) if min_dist != float('inf') else 999.0
    
    return sorted_swings


def detect_equal_levels(swings, swing_type='high', tolerances=None):
    """Detect pairs of equal highs/lows at various tolerances."""
    if tolerances is None:
        tolerances = EQUAL_HL_TOLERANCES
    max_tol = max(tolerances)
    
    typed = [s for s in swings if s['type'] == swing_type]
    typed.sort(key=lambda s: s['bar_index'])
    
    pairs = []
    for i in range(len(typed)):
        for j in range(i + 1, min(i + 20, len(typed))):
            pip_diff = abs(typed[i]['price'] - typed[j]['price']) / PIP
            if pip_diff <= max_tol:
                pairs.append({
                    'type': swing_type,
                    'swing1_idx': typed[i]['bar_index'],
                    'swing2_idx': typed[j]['bar_index'],
                    'swing1_time': typed[i]['time'],
                    'swing2_time': typed[j]['time'],
                    'price1': typed[i]['price'],
                    'price2': typed[j]['price'],
                    'pip_diff': round(pip_diff, 2),
                    'avg_price': (typed[i]['price'] + typed[j]['price']) / 2,
                })
    
    return pairs


# ─── Displacement Detection (runs on ANY TF bars natively) ────
def detect_displacement(bars, atrs, tf_label='1m'):
    """Detect displacement candles natively on given bars."""
    displacements = []
    
    for i in range(1, len(bars)):
        bar = bars[i]
        atr = atrs[i]
        if atr is None or atr == 0:
            continue
        
        body = abs(bar['close'] - bar['open'])
        bar_range = bar['high'] - bar['low']
        if bar_range == 0:
            continue
        
        body_ratio = body / bar_range
        atr_multiple = bar_range / atr
        
        direction = 'bullish' if bar['close'] > bar['open'] else 'bearish'
        
        disp = {
            'bar_index': i,
            'time': bar['time'],
            'direction': direction,
            'body_pips': round(body / PIP, 2),
            'range_pips': round(bar_range / PIP, 2),
            'body_ratio': round(body_ratio, 4),
            'atr_multiple': round(atr_multiple, 4),
            'atr_value': round(atr / PIP, 2),
            'forex_day': bar['forex_day'],
            'session': bar['session'],
            'ny_window_a': bar.get('ny_window_a', False),
            'ny_window_b': bar.get('ny_window_b', False),
            'tf': tf_label,
            'qualifies': {},
        }
        
        for atr_m in DISP_ATR_MULTS:
            for br in DISP_BODY_RATIOS:
                meets_atr = atr_multiple >= atr_m
                meets_body = body_ratio >= br
                key = f"atr{atr_m}_br{br}"
                disp['qualifies'][key] = {
                    'and': meets_atr and meets_body,
                    'or': meets_atr or meets_body,
                    'atr_only': meets_atr,
                    'body_only': meets_body,
                }
        
        loosest_key = f"atr{DISP_ATR_MULTS[0]}_br{DISP_BODY_RATIOS[0]}"
        if disp['qualifies'][loosest_key]['or']:
            displacements.append(disp)
    
    return displacements


# ─── Asia Range (session-level, TF-independent) ──────────────
def compute_asia_ranges(bars_1m):
    """Compute Asia session range per forex day. Uses 1m bars for precision."""
    day_bars = defaultdict(list)
    for bar in bars_1m:
        if bar['session'] == 'asia':
            day_bars[bar['forex_day']].append(bar)
    
    ranges = []
    for day in sorted(day_bars.keys()):
        asia_bars = day_bars[day]
        if not asia_bars:
            continue
        high = max(b['high'] for b in asia_bars)
        low = min(b['low'] for b in asia_bars)
        range_pips = round((high - low) / PIP, 1)
        
        ranges.append({
            'forex_day': day,
            'high': high,
            'low': low,
            'range_pips': range_pips,
            'bar_count': len(asia_bars),
            'start_time': asia_bars[0]['time'],  # NY time
            'end_time': asia_bars[-1]['time'],    # NY time
            'classifications': {str(t): ('TIGHT' if range_pips < t else 'WIDE') for t in ASIA_THRESHOLDS},
        })
    
    return ranges


# ─── Order Block Detection (runs on ANY TF bars natively) ─────
def detect_order_blocks(bars, displacements, tf_label='1m'):
    """Detect OBs as the last opposing candle before a displacement candle."""
    obs = []
    mid_key = f"atr1.5_br0.6"
    
    disp_indices = set()
    for d in displacements:
        if d['qualifies'].get(mid_key, {}).get('and', False):
            disp_indices.add(d['bar_index'])
    
    for d in displacements:
        if d['bar_index'] not in disp_indices:
            continue
        
        ob_idx = None
        for j in range(d['bar_index'] - 1, max(d['bar_index'] - 20, -1), -1):
            prev = bars[j]
            if d['direction'] == 'bullish' and prev['close'] < prev['open']:
                ob_idx = j
                break
            elif d['direction'] == 'bearish' and prev['close'] > prev['open']:
                ob_idx = j
                break
        
        if ob_idx is None:
            continue
        
        ob_bar = bars[ob_idx]
        
        zone_wick = {'top': ob_bar['high'], 'bottom': ob_bar['low']}
        zone_body = {'top': max(ob_bar['open'], ob_bar['close']),
                     'bottom': min(ob_bar['open'], ob_bar['close'])}
        
        # Track retests
        look_ahead = 100 if tf_label == '1m' else 50 if tf_label == '5m' else 30
        retests = []
        for j in range(ob_idx + 1, min(ob_idx + look_ahead, len(bars))):
            bar = bars[j]
            retested = False
            if d['direction'] == 'bullish':
                if bar['low'] <= zone_wick['top']:
                    retested = True
            else:
                if bar['high'] >= zone_wick['bottom']:
                    retested = True
            
            if retested:
                retests.append({
                    'bar_index': j,
                    'time': bar['time'],
                    'bars_since_ob': j - ob_idx,
                })
        
        obs.append({
            'ob_bar_index': ob_idx,
            'ob_time': ob_bar['time'],
            'disp_bar_index': d['bar_index'],
            'disp_time': d['time'],
            'direction': d['direction'],
            'zone_wick': zone_wick,
            'zone_body': zone_body,
            'forex_day': ob_bar.get('forex_day', ''),
            'retests': retests,
            'total_retests': len(retests),
            'tf': tf_label,
        })
    
    return obs


# ─── FVG ↔ Displacement Cross-Reference ──────────────────────
def cross_reference_disp_fvg(displacements, fvgs):
    """Mark displacement candles that also created an FVG."""
    fvg_b_indices = set()
    for fvg in fvgs:
        if fvg['gap_pips'] >= 0.5:
            fvg_b_indices.add(fvg['bar_index'] - 1)
    
    for d in displacements:
        d['created_fvg'] = d['bar_index'] in fvg_b_indices
    
    return displacements


# ─── NY Window Events ─────────────────────────────────────────
def collect_ny_window_events(bars, fvgs, swings, displacements, tf_label='1m'):
    """Collect events within NY reversal windows."""
    events_a = []
    events_b = []
    
    min_fvg = 1.0 if tf_label == '1m' else 2.0 if tf_label == '5m' else 3.0
    
    for fvg in fvgs:
        if fvg['gap_pips'] >= min_fvg:
            bar = bars[fvg['bar_index']]
            if bar.get('ny_window_a'):
                events_a.append({'type': 'fvg', 'subtype': fvg['type'], 'time': fvg['detect_time'],
                                 'bar_index': fvg['bar_index'], 'gap_pips': fvg['gap_pips']})
            if bar.get('ny_window_b'):
                events_b.append({'type': 'fvg', 'subtype': fvg['type'], 'time': fvg['detect_time'],
                                 'bar_index': fvg['bar_index'], 'gap_pips': fvg['gap_pips']})
    
    for s in swings:
        bar = bars[s['bar_index']]
        if bar.get('ny_window_a'):
            events_a.append({'type': 'swing', 'subtype': s['type'], 'time': s['time'],
                             'bar_index': s['bar_index'], 'price': s['price']})
        if bar.get('ny_window_b'):
            events_b.append({'type': 'swing', 'subtype': s['type'], 'time': s['time'],
                             'bar_index': s['bar_index'], 'price': s['price']})
    
    mid_key = f"atr1.5_br0.6"
    for d in displacements:
        if d['qualifies'].get(mid_key, {}).get('and', False):
            if d['ny_window_a']:
                events_a.append({'type': 'displacement', 'subtype': d['direction'], 'time': d['time'],
                                 'bar_index': d['bar_index'], 'range_pips': d['range_pips']})
            if d['ny_window_b']:
                events_b.append({'type': 'displacement', 'subtype': d['direction'], 'time': d['time'],
                                 'bar_index': d['bar_index'], 'range_pips': d['range_pips']})
    
    return events_a, events_b


# ─── PDH/PDL Computation ─────────────────────────────────────
def compute_pdh_pdl(bars_1m):
    """Compute previous day high/low and midnight open per forex day."""
    day_bars = defaultdict(list)
    for bar in bars_1m:
        day_bars[bar['forex_day']].append(bar)
    
    days = sorted(day_bars.keys())
    levels = {}
    
    for i, day in enumerate(days):
        db = day_bars[day]
        day_high = max(b['high'] for b in db)
        day_low = min(b['low'] for b in db)
        
        # Midnight open: first bar at or after 00:00 NY
        midnight_open = None
        for b in db:
            if b['dt_ny'].hour >= 0 and b['dt_ny'].hour < 17:
                midnight_open = b['open']
                break
        if midnight_open is None and db:
            midnight_open = db[0]['open']
        
        levels[day] = {
            'day_high': day_high,
            'day_low': day_low,
            'midnight_open': midnight_open,
        }
        
        if i > 0:
            prev_day = days[i-1]
            levels[day]['pdh'] = levels[prev_day]['day_high']
            levels[day]['pdl'] = levels[prev_day]['day_low']
    
    return levels


# ─── Session Boundaries for Chart Markers ─────────────────────
def compute_session_boundaries(forex_days):
    """Compute session start/end timestamps for visual markers on charts.
    Returns list of {session, label, start_time, end_time, color} for each day."""
    boundaries = []
    
    SESSION_STYLES = {
        'asia':  {'label': 'Asia 19:00–00:00', 'color': 'rgba(156,39,176,0.15)', 'border': 'rgba(156,39,176,0.5)'},
        'lokz':  {'label': 'LOKZ 02:00–05:00', 'color': 'rgba(41,98,255,0.10)',  'border': 'rgba(41,98,255,0.4)'},
        'nyokz': {'label': 'NYOKZ 07:00–10:00','color': 'rgba(247,197,72,0.10)', 'border': 'rgba(247,197,72,0.4)'},
    }
    
    # NY reversal windows
    WINDOW_STYLES = {
        'ny_a': {'label': 'NY-A 08:00–09:00', 'color': 'rgba(239,83,80,0.06)',  'border': 'rgba(239,83,80,0.3)'},
        'ny_b': {'label': 'NY-B 10:00–11:00', 'color': 'rgba(38,166,154,0.06)', 'border': 'rgba(38,166,154,0.3)'},
    }
    
    for day_str in forex_days:
        day = datetime.strptime(day_str, '%Y-%m-%d')
        prev_day = day - timedelta(days=1)
        
        # Asia: 19:00-00:00 NY of the PREVIOUS calendar day (since forex day starts at 17:00 NY)
        asia_start = prev_day.replace(hour=19, minute=0, second=0)
        asia_end = day.replace(hour=0, minute=0, second=0)
        boundaries.append({
            'forex_day': day_str,
            'session': 'asia',
            'start_time': asia_start.strftime('%Y-%m-%dT%H:%M:%S'),
            'end_time': asia_end.strftime('%Y-%m-%dT%H:%M:%S'),
            **SESSION_STYLES['asia'],
        })
        
        # LOKZ: 02:00-05:00 NY
        lokz_start = day.replace(hour=2, minute=0, second=0)
        lokz_end = day.replace(hour=5, minute=0, second=0)
        boundaries.append({
            'forex_day': day_str,
            'session': 'lokz',
            'start_time': lokz_start.strftime('%Y-%m-%dT%H:%M:%S'),
            'end_time': lokz_end.strftime('%Y-%m-%dT%H:%M:%S'),
            **SESSION_STYLES['lokz'],
        })
        
        # NYOKZ: 07:00-10:00 NY
        nyokz_start = day.replace(hour=7, minute=0, second=0)
        nyokz_end = day.replace(hour=10, minute=0, second=0)
        boundaries.append({
            'forex_day': day_str,
            'session': 'nyokz',
            'start_time': nyokz_start.strftime('%Y-%m-%dT%H:%M:%S'),
            'end_time': nyokz_end.strftime('%Y-%m-%dT%H:%M:%S'),
            **SESSION_STYLES['nyokz'],
        })
        
        # NY Window A: 08:00-09:00 NY
        boundaries.append({
            'forex_day': day_str,
            'session': 'ny_a',
            'start_time': day.replace(hour=8, minute=0).strftime('%Y-%m-%dT%H:%M:%S'),
            'end_time': day.replace(hour=9, minute=0).strftime('%Y-%m-%dT%H:%M:%S'),
            **WINDOW_STYLES['ny_a'],
        })
        
        # NY Window B: 10:00-11:00 NY
        boundaries.append({
            'forex_day': day_str,
            'session': 'ny_b',
            'start_time': day.replace(hour=10, minute=0).strftime('%Y-%m-%dT%H:%M:%S'),
            'end_time': day.replace(hour=11, minute=0).strftime('%Y-%m-%dT%H:%M:%S'),
            **WINDOW_STYLES['ny_b'],
        })
    
    return boundaries


# ─── Process One Timeframe ────────────────────────────────────
def process_timeframe(bars, tf_label, forex_days):
    """Run all detection algorithms on one timeframe's bars. Returns detection results."""
    config = TF_CONFIG[tf_label]
    
    print(f"\n  ── Processing {tf_label} ({len(bars)} bars) ──")
    
    # ATR
    atrs = compute_atr(bars, period=14)
    for i, bar in enumerate(bars):
        bar['atr'] = round(atrs[i] / PIP, 2) if atrs[i] is not None else None
    
    # FVGs
    fvgs = detect_fvgs(bars, atrs, tf_label)
    print(f"    FVGs: {len(fvgs)} (bull: {sum(1 for f in fvgs if f['type']=='bullish')}, bear: {sum(1 for f in fvgs if f['type']=='bearish')})")
    
    fvg_thresholds = config['fvg_thresh']
    fvg_stats = {}
    for day in forex_days:
        day_fvgs = [f for f in fvgs if f['forex_day'] == day]
        fvg_stats[day] = {}
        for t in fvg_thresholds:
            filtered = [f for f in day_fvgs if f['gap_pips'] >= t]
            fvg_stats[day][str(t)] = {
                'count': len(filtered),
                'bullish': sum(1 for f in filtered if f['type'] == 'bullish'),
                'bearish': sum(1 for f in filtered if f['type'] == 'bearish'),
                'vi_confluent': sum(1 for f in filtered if f['vi_confluent']),
                'median_gap': round(sorted(f['gap_pips'] for f in filtered)[len(filtered)//2], 2) if filtered else 0,
            }
    
    # Swings
    swings = detect_swings(bars, n=SWING_N, tf_label=tf_label)
    swings = compute_swing_height(swings)
    print(f"    Swings: {len(swings)} (highs: {sum(1 for s in swings if s['type']=='high')}, lows: {sum(1 for s in swings if s['type']=='low')})")
    
    swing_height_thresholds = config['swing_height_thresh']
    equal_tol = config['equal_tol']
    
    equal_highs = detect_equal_levels(swings, 'high', equal_tol)
    equal_lows = detect_equal_levels(swings, 'low', equal_tol)
    
    swing_stats = {}
    for day in forex_days:
        day_swings = [s for s in swings if s['forex_day'] == day]
        swing_stats[day] = {}
        for t in swing_height_thresholds:
            filtered = [s for s in day_swings if s['height_pips'] >= t]
            swing_stats[day][str(t)] = {
                'count': len(filtered),
                'highs': sum(1 for s in filtered if s['type'] == 'high'),
                'lows': sum(1 for s in filtered if s['type'] == 'low'),
                'avg_strength': round(sum(s['strength'] for s in filtered) / len(filtered), 1) if filtered else 0,
            }
    
    # Displacement
    displacements = detect_displacement(bars, atrs, tf_label)
    displacements = cross_reference_disp_fvg(displacements, fvgs)
    print(f"    Displacements: {len(displacements)} (FVG-creating: {sum(1 for d in displacements if d['created_fvg'])})")
    
    disp_stats = {}
    for day in forex_days:
        day_disps = [d for d in displacements if d['forex_day'] == day]
        disp_stats[day] = {}
        for atr_m in DISP_ATR_MULTS:
            for br in DISP_BODY_RATIOS:
                key = f"atr{atr_m}_br{br}"
                and_count = sum(1 for d in day_disps if d['qualifies'][key]['and'])
                or_count = sum(1 for d in day_disps if d['qualifies'][key]['or'])
                disp_stats[day][key] = {'and': and_count, 'or': or_count}
    
    # Order Blocks
    obs = detect_order_blocks(bars, displacements, tf_label)
    print(f"    Order Blocks: {len(obs)}")
    
    # NY Window events
    events_a, events_b = collect_ny_window_events(bars, fvgs, swings, displacements, tf_label)
    print(f"    NY Window A events: {len(events_a)}, B events: {len(events_b)}")
    
    return {
        'fvgs': fvgs,
        'fvg_thresholds': fvg_thresholds,
        'fvg_stats': fvg_stats,
        'swings': swings,
        'swing_height_thresholds': swing_height_thresholds,
        'equal_highs': equal_highs,
        'equal_lows': equal_lows,
        'equal_tolerances': equal_tol,
        'swing_stats': swing_stats,
        'displacements': displacements,
        'disp_stats': disp_stats,
        'order_blocks': obs,
        'ny_events_a': events_a,
        'ny_events_b': events_b,
    }


# ─── Main Pipeline ────────────────────────────────────────────
def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    print("Loading CSV data...")
    bars_1m = load_csv(CSV_PATH)
    print(f"  Loaded {len(bars_1m)} bars")
    
    print("Assigning forex days and sessions (NY time)...")
    bars_1m = assign_forex_day(bars_1m)
    bars_1m = assign_session(bars_1m)
    
    forex_days = sorted(set(b['forex_day'] for b in bars_1m))
    print(f"  Forex days: {forex_days}")
    
    print("Aggregating to 5m and 15m...")
    bars_5m = aggregate_bars(bars_1m, 5)
    bars_15m = aggregate_bars(bars_1m, 15)
    print(f"  5m: {len(bars_5m)} bars, 15m: {len(bars_15m)} bars")
    
    # ── Run detections natively on EACH timeframe ──
    all_bars = {'1m': bars_1m, '5m': bars_5m, '15m': bars_15m}
    tf_results = {}
    
    for tf_label in ['1m', '5m', '15m']:
        tf_results[tf_label] = process_timeframe(all_bars[tf_label], tf_label, forex_days)
    
    # ── Asia ranges (session-level, TF-independent) ──
    print("\nComputing Asia ranges...")
    asia_ranges = compute_asia_ranges(bars_1m)
    for ar in asia_ranges:
        print(f"  {ar['forex_day']}: {ar['range_pips']} pips")
    
    # ── PDH/PDL ──
    print("Computing PDH/PDL levels...")
    pdh_pdl = compute_pdh_pdl(bars_1m)
    
    # ── Session boundaries ──
    print("Computing session boundaries...")
    session_boundaries = compute_session_boundaries(forex_days)
    
    # ═══════════════════════════════════════════════════════════
    # Export JSON Files
    # ═══════════════════════════════════════════════════════════
    print("\n═══ Exporting JSON data files ═══")
    
    def serialize_bars(bar_list):
        """Serialize bars for JSON — strip datetime objects, keep NY time strings."""
        out = []
        for b in bar_list:
            sb = {k: v for k, v in b.items() if k not in ('dt_utc', 'dt_ny', 'time_utc')}
            out.append(sb)
        return out
    
    # 1. Candle data (per day, all TFs)
    for day in forex_days:
        day_data = {}
        for tf_label, bar_list in all_bars.items():
            day_bars = [b for b in bar_list if b['forex_day'] == day]
            day_data[tf_label] = serialize_bars(day_bars)
        
        path = os.path.join(OUTPUT_DIR, f"candles_{day}.json")
        with open(path, 'w') as f:
            json.dump(day_data, f)
        print(f"  candles_{day}.json  (1m:{len(day_data['1m'])}, 5m:{len(day_data['5m'])}, 15m:{len(day_data['15m'])})")
    
    # 2. Per-TF detection data
    for tf_label in ['1m', '5m', '15m']:
        r = tf_results[tf_label]
        
        # FVG data
        fvg_export = {
            'fvgs': r['fvgs'],
            'thresholds': r['fvg_thresholds'],
            'stats': r['fvg_stats'],
        }
        path = os.path.join(OUTPUT_DIR, f"fvg_data_{tf_label}.json")
        with open(path, 'w') as f:
            json.dump(fvg_export, f)
        print(f"  fvg_data_{tf_label}.json ({len(r['fvgs'])} FVGs)")
        
        # Swing data
        swing_export = {
            'swings': r['swings'],
            'equal_highs': r['equal_highs'],
            'equal_lows': r['equal_lows'],
            'height_thresholds': r['swing_height_thresholds'],
            'equal_tolerances': r['equal_tolerances'],
            'stats': r['swing_stats'],
        }
        path = os.path.join(OUTPUT_DIR, f"swing_data_{tf_label}.json")
        with open(path, 'w') as f:
            json.dump(swing_export, f)
        print(f"  swing_data_{tf_label}.json ({len(r['swings'])} swings)")
        
        # Displacement data
        disp_export = {
            'displacements': r['displacements'],
            'atr_multipliers': DISP_ATR_MULTS,
            'body_ratios': DISP_BODY_RATIOS,
            'stats': r['disp_stats'],
        }
        path = os.path.join(OUTPUT_DIR, f"displacement_data_{tf_label}.json")
        with open(path, 'w') as f:
            json.dump(disp_export, f)
        print(f"  displacement_data_{tf_label}.json ({len(r['displacements'])} candidates)")
        
        # OB data
        ob_export = {
            'order_blocks': r['order_blocks'],
            'staleness_bars': OB_STALENESS_BARS,
        }
        path = os.path.join(OUTPUT_DIR, f"ob_data_{tf_label}.json")
        with open(path, 'w') as f:
            json.dump(ob_export, f)
        print(f"  ob_data_{tf_label}.json ({len(r['order_blocks'])} OBs)")
        
        # NY window events
        ny_export = {
            'window_a': r['ny_events_a'],
            'window_b': r['ny_events_b'],
            'window_a_ny': list(NY_WINDOW_A_NY),
            'window_b_ny': list(NY_WINDOW_B_NY),
        }
        path = os.path.join(OUTPUT_DIR, f"ny_windows_data_{tf_label}.json")
        with open(path, 'w') as f:
            json.dump(ny_export, f)
        print(f"  ny_windows_data_{tf_label}.json (A:{len(r['ny_events_a'])}, B:{len(r['ny_events_b'])})")
    
    # 3. Asia range data (TF-independent)
    with open(os.path.join(OUTPUT_DIR, "asia_data.json"), 'w') as f:
        json.dump({'ranges': asia_ranges, 'thresholds': ASIA_THRESHOLDS}, f)
    print(f"  asia_data.json ({len(asia_ranges)} sessions)")
    
    # 4. PDH/PDL levels
    with open(os.path.join(OUTPUT_DIR, "levels_data.json"), 'w') as f:
        json.dump(pdh_pdl, f)
    print(f"  levels_data.json")
    
    # 5. Session boundaries
    with open(os.path.join(OUTPUT_DIR, "session_boundaries.json"), 'w') as f:
        json.dump(session_boundaries, f)
    print(f"  session_boundaries.json ({len(session_boundaries)} markers)")
    
    # 6. Metadata
    metadata = {
        'forex_days': forex_days,
        'total_bars_1m': len(bars_1m),
        'total_bars_5m': len(bars_5m),
        'total_bars_15m': len(bars_15m),
        'pip': PIP,
        'timezone': 'America/New_York (EST, UTC-5)',
        'sessions_ny': {k: list(v) for k, v in SESSIONS_NY.items()},
        'ny_windows_ny': {'a': list(NY_WINDOW_A_NY), 'b': list(NY_WINDOW_B_NY)},
        'tf_config': {
            '1m': {'fvg_thresholds': FVG_THRESHOLDS, 'swing_height_thresholds': SWING_HEIGHT_THRESHOLDS, 'equal_tolerances': EQUAL_HL_TOLERANCES},
            '5m': {'fvg_thresholds': FVG_THRESHOLDS_5M, 'swing_height_thresholds': SWING_HEIGHT_THRESHOLDS_5M, 'equal_tolerances': EQUAL_HL_TOLERANCES_5M},
            '15m': {'fvg_thresholds': FVG_THRESHOLDS_15M, 'swing_height_thresholds': SWING_HEIGHT_THRESHOLDS_15M, 'equal_tolerances': EQUAL_HL_TOLERANCES_15M},
        },
        'asia_thresholds': ASIA_THRESHOLDS,
        'disp_atr_multipliers': DISP_ATR_MULTS,
        'disp_body_ratios': DISP_BODY_RATIOS,
        'ob_staleness_bars': OB_STALENESS_BARS,
        'swing_n': SWING_N,
        'swing_strength_cap': SWING_STRENGTH_CAP,
    }
    with open(os.path.join(OUTPUT_DIR, "metadata.json"), 'w') as f:
        json.dump(metadata, f, indent=2)
    print(f"  metadata.json")
    
    # ── Also keep backward-compat files for the current charts during transition ──
    # (these will be replaced once charts are updated)
    # We write the 1m versions as the old file names too
    r1m = tf_results['1m']
    with open(os.path.join(OUTPUT_DIR, "fvg_data.json"), 'w') as f:
        json.dump({'fvgs': r1m['fvgs'], 'thresholds': r1m['fvg_thresholds'], 'stats': r1m['fvg_stats']}, f)
    with open(os.path.join(OUTPUT_DIR, "swing_data.json"), 'w') as f:
        json.dump({'swings': r1m['swings'], 'equal_highs': r1m['equal_highs'], 'equal_lows': r1m['equal_lows'],
                    'height_thresholds': r1m['swing_height_thresholds'], 'equal_tolerances': r1m['equal_tolerances'], 'stats': r1m['swing_stats']}, f)
    with open(os.path.join(OUTPUT_DIR, "displacement_data.json"), 'w') as f:
        json.dump({'displacements': r1m['displacements'], 'atr_multipliers': DISP_ATR_MULTS, 'body_ratios': DISP_BODY_RATIOS, 'stats': r1m['disp_stats']}, f)
    with open(os.path.join(OUTPUT_DIR, "ob_data.json"), 'w') as f:
        json.dump({'order_blocks': r1m['order_blocks'], 'staleness_bars': OB_STALENESS_BARS}, f)
    with open(os.path.join(OUTPUT_DIR, "ny_windows_data.json"), 'w') as f:
        json.dump({'window_a': r1m['ny_events_a'], 'window_b': r1m['ny_events_b']}, f)
    print("  (backward-compat legacy files updated)")
    
    print(f"\n✓ All data exported to {OUTPUT_DIR}")
    files = [f for f in os.listdir(OUTPUT_DIR) if f.endswith('.json')]
    print(f"  JSON files: {len(files)}")


if __name__ == '__main__':
    main()
