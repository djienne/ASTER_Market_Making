import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from backtester import optimize_params
from intensity import calculate_intensity_params
from utils import (
    get_fallback_tick_size,
    load_and_process_orderbook_data,
    load_trades_data,
    normalize_symbol_base,
    parse_arguments,
    resolve_trades_csv_path,
    save_avellaneda_params_atomic,
)
from volatility import calculate_volatility


logging.getLogger('numba').setLevel(logging.WARNING)

DEFAULT_MIN_SPREAD_BPS = 5.0
DEFAULT_MAX_SPREAD_BPS = 200.0
SMALL_NUMBER = 1e-12
SMALL_GAMMA = 1e-8


def normalize_spread_limits_bps(spread_limits) -> dict:
    """Return validated spread guardrails in basis points."""
    default_limits = {"min": DEFAULT_MIN_SPREAD_BPS, "max": DEFAULT_MAX_SPREAD_BPS}
    if not isinstance(spread_limits, dict):
        return default_limits

    try:
        min_bps = float(spread_limits.get("min", DEFAULT_MIN_SPREAD_BPS))
        max_bps = float(spread_limits.get("max", DEFAULT_MAX_SPREAD_BPS))
    except (TypeError, ValueError):
        return default_limits

    if (
        not np.isfinite(min_bps)
        or not np.isfinite(max_bps)
        or min_bps < 0.0
        or max_bps <= 0.0
        or min_bps > max_bps
    ):
        return default_limits

    return {"min": min_bps, "max": max_bps}



def clamp_quote_spread_bps(raw_bps: float, side_label: str, spread_limits_bps: dict) -> tuple[float, str | None]:
    """Clamp a computed quote spread to configured basis-point guardrails."""
    min_bps = spread_limits_bps["min"]
    max_bps = spread_limits_bps["max"]
    clamped_bps = min(max(raw_bps, min_bps), max_bps)

    if np.isclose(clamped_bps, raw_bps, rtol=0.0, atol=1e-12):
        return clamped_bps, None

    warning = (
        f"WARNING: {side_label} spread {raw_bps:.2f} bps was outside the configured "
        f"{min_bps:.2f}-{max_bps:.2f} bps range and was clamped to {clamped_bps:.2f} bps."
    )
    return clamped_bps, warning



def sanitize_series(values, *, positive_only: bool = False) -> list[float]:
    """Replace non-finite values and optionally non-positive values, then fill gaps."""
    series = pd.Series(values, dtype="float64").replace([np.inf, -np.inf], np.nan)
    if positive_only:
        series = series.where(series > 0.0)
    return series.ffill().bfill().tolist()



def trailing_mean(values, *, window: int, positive_only: bool = False, non_negative_only: bool = False) -> float:
    """Mean of the latest valid values in a sequence."""
    if window <= 0:
        return float("nan")

    series = pd.Series(values, dtype="float64").replace([np.inf, -np.inf], np.nan)
    if positive_only:
        series = series.where(series > 0.0)
    if non_negative_only:
        series = series.where(series >= 0.0)

    series = series.dropna()
    if series.empty:
        return float("nan")

    return float(series.iloc[-window:].mean())



def last_valid_value(values, *, positive_only: bool = False, non_negative_only: bool = False) -> float:
    """Return the latest valid finite value from a sequence."""
    series = pd.Series(values, dtype="float64").replace([np.inf, -np.inf], np.nan)
    if positive_only:
        series = series.where(series > 0.0)
    if non_negative_only:
        series = series.where(series >= 0.0)

    series = series.dropna()
    if series.empty:
        return float("nan")

    return float(series.iloc[-1])



def safe_float(value, default: float = 0.0) -> float:
    """Convert to float, falling back when the value is invalid."""
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return float(default)

    if not np.isfinite(parsed):
        return float(default)

    return parsed



def stable_liquidity_term(gamma: float, k: float) -> float:
    """Stable evaluation of (1/gamma) * log(1 + gamma/k) with the gamma->0 limit."""
    gamma = float(gamma)
    k = float(k)

    if not np.isfinite(gamma) or gamma < 0.0:
        raise ValueError(f"gamma must be finite and non-negative, got {gamma!r}")
    if not np.isfinite(k) or k <= 0.0:
        raise ValueError(f"k must be finite and strictly positive, got {k!r}")

    if abs(gamma) < SMALL_GAMMA:
        return 1.0 / k

    ratio = gamma / k
    if ratio <= -1.0 + SMALL_NUMBER:
        raise ValueError(f"Invalid gamma/k combination for log1p: gamma={gamma}, k={k}")

    return float(np.log1p(ratio) / gamma)



def round_up_to_tick(price: float, tick_size: float) -> float:
    """Round a price up to the nearest valid tick."""
    return float(np.ceil((price - SMALL_NUMBER) / tick_size) * tick_size)



def round_down_to_tick(price: float, tick_size: float) -> float:
    """Round a price down to the nearest valid tick."""
    return float(np.floor((price + SMALL_NUMBER) / tick_size) * tick_size)



def apply_tick_rounding(ask_price: float, bid_price: float, tick_size: float | None) -> tuple[float, float, str | None]:
    """Snap quotes to the tick grid while keeping ask strictly above bid."""
    if tick_size is None or not np.isfinite(tick_size) or tick_size <= 0.0:
        return ask_price, bid_price, None

    snapped_ask = round_up_to_tick(ask_price, tick_size)
    snapped_bid = round_down_to_tick(bid_price, tick_size)

    if snapped_bid < snapped_ask:
        return snapped_ask, snapped_bid, None

    snapped_ask = round_up_to_tick(snapped_bid + tick_size, tick_size)
    warning = (
        "WARNING: Tick rounding caused bid and ask to collide. "
        "The ask was widened by one additional tick to preserve a valid market."
    )
    return snapped_ask, snapped_bid, warning



def validate_quote_inputs(
    mid_price: float,
    gamma: float,
    sigma: float,
    time_horizon: float,
    k_buy: float,
    k_sell: float,
) -> list[str]:
    """Return a list of input-validation errors for quote generation."""
    errors: list[str] = []

    if not np.isfinite(mid_price) or mid_price <= 0.0:
        errors.append(f"mid_price must be finite and > 0, got {mid_price!r}")
    if not np.isfinite(gamma) or gamma < 0.0:
        errors.append(f"gamma must be finite and >= 0, got {gamma!r}")
    if not np.isfinite(sigma) or sigma < 0.0:
        errors.append(f"sigma must be finite and >= 0, got {sigma!r}")
    if not np.isfinite(time_horizon) or time_horizon < 0.0:
        errors.append(f"time_horizon must be finite and >= 0, got {time_horizon!r}")
    if not np.isfinite(k_buy) or k_buy <= 0.0:
        errors.append(f"k_buy must be finite and > 0, got {k_buy!r}")
    if not np.isfinite(k_sell) or k_sell <= 0.0:
        errors.append(f"k_sell must be finite and > 0, got {k_sell!r}")

    return errors



def load_config():
    """Load configuration from config.json."""
    config_path = Path(__file__).parent / 'config.json'
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"Warning: config.json not found at {config_path}. Using default values.")
        return {
            "avellaneda_calculation": {
                "recent_param_periods": 4,
                "data_completeness_threshold": 0.90,
                "max_gap_seconds": 60,
                "spread_limits_bps": {
                    "min": DEFAULT_MIN_SPREAD_BPS,
                    "max": DEFAULT_MAX_SPREAD_BPS,
                },
                "ma_window_config": {
                    "short_period_threshold_minutes": 480,
                    "medium_period_threshold_minutes": 1200,
                    "short_period_ma_window": 3,
                    "medium_period_ma_window": 2,
                    "long_period_ma_window": 1,
                },
                "inventory": 0,
                "sigma_is_return_vol": True,
                "snap_quotes_to_tick": True,
            }
        }



def get_ma_window(window_minutes, config):
    """Calculate moving average window based on analysis period length."""
    ma_config = config['avellaneda_calculation']['ma_window_config']

    if window_minutes <= ma_config['short_period_threshold_minutes']:
        return ma_config['short_period_ma_window']
    if window_minutes < ma_config['medium_period_threshold_minutes']:
        return ma_config['medium_period_ma_window']
    return ma_config['long_period_ma_window']



def calculate_final_quotes(
    ticker,
    gamma,
    sigma,
    A_buy,
    k_buy,
    A_sell,
    k_sell,
    time_horizon,
    mid_price_df,
    ma_window,
    window_minutes,
    garch_sigma,
    rolling_sigma,
    spread_limits_bps,
    avg_backtest_pnl=None,
    total_buys=0,
    total_sells=0,
    avg_buys_per_period=0,
    avg_sells_per_period=0,
    tick_size=None,
    inventory=0.0,
    sigma_is_return_vol=True,
    snap_quotes_to_tick=True,
):
    """
    Calculate reservation price and quotes using Avellaneda-Stoikov style formulas.

    Notes:
      * The liquidity term uses side-specific k values.
      * A_buy / A_sell are preserved in the output because they remain useful for diagnostics,
        even though they do not enter the closed-form quote distance under the exponential
        intensity specification used here.
      * When sigma is estimated as return volatility, it is converted to price volatility as
        sigma_price = sigma * mid_price before applying the reservation-price / spread formula.
    """
    s = float(mid_price_df['mid_price'].iloc[-1])
    q = safe_float(inventory, default=0.0)
    spread_limits_bps = normalize_spread_limits_bps(spread_limits_bps)

    errors = validate_quote_inputs(s, gamma, sigma, time_horizon, k_buy, k_sell)
    if errors:
        raise ValueError("Invalid quote inputs: " + "; ".join(errors))

    sigma_price = float(sigma * s) if sigma_is_return_vol else float(sigma)
    risk_term = float(gamma * (sigma_price ** 2) * time_horizon)

    log_term_buy = stable_liquidity_term(gamma, k_buy)
    log_term_sell = stable_liquidity_term(gamma, k_sell)

    raw_delta_a = log_term_buy + (0.5 - q) * risk_term
    raw_delta_b = log_term_sell + (0.5 + q) * risk_term
    raw_delta_a_bps = (raw_delta_a / s) * 10000.0
    raw_delta_b_bps = (raw_delta_b / s) * 10000.0

    delta_a_bps, ask_warning = clamp_quote_spread_bps(raw_delta_a_bps, "Ask", spread_limits_bps)
    delta_b_bps, bid_warning = clamp_quote_spread_bps(raw_delta_b_bps, "Bid", spread_limits_bps)

    clamped_delta_a = s * (delta_a_bps / 10000.0)
    clamped_delta_b = s * (delta_b_bps / 10000.0)
    r = s - q * risk_term

    pre_tick_ask_price = s + clamped_delta_a
    pre_tick_bid_price = s - clamped_delta_b

    rounding_warning = None
    if snap_quotes_to_tick:
        ask_price, bid_price, rounding_warning = apply_tick_rounding(pre_tick_ask_price, pre_tick_bid_price, tick_size)
    else:
        ask_price, bid_price = pre_tick_ask_price, pre_tick_bid_price

    delta_a = ask_price - s
    delta_b = s - bid_price
    delta_a_bps = (delta_a / s) * 10000.0
    delta_b_bps = (delta_b / s) * 10000.0

    warnings = [warning for warning in (ask_warning, bid_warning, rounding_warning) if warning]

    result = {
        "ticker": ticker,
        "timestamp": pd.Timestamp.utcnow().isoformat(),
        "spread_limits_bps": {
            "min": float(spread_limits_bps["min"]),
            "max": float(spread_limits_bps["max"]),
        },
        "market_data": {
            "mid_price": float(s),
            "sigma": float(sigma),
            "sigma_price": float(sigma_price),
            "sigma_is_return_vol": bool(sigma_is_return_vol),
            "A_buy": float(A_buy),
            "k_buy": float(k_buy),
            "A_sell": float(A_sell),
            "k_sell": float(k_sell),
            "garch_sigma": float(garch_sigma) if pd.notna(garch_sigma) else None,
            "rolling_sigma": float(rolling_sigma) if pd.notna(rolling_sigma) else None,
            "tick_size": float(tick_size) if tick_size is not None and np.isfinite(tick_size) else None,
        },
        "optimal_parameters": {"gamma": float(gamma), "time_horizon_days": float(time_horizon)},
        "current_state": {"inventory": q, "minutes_window": window_minutes, "ma_window": ma_window},
        "calculated_values": {
            "reservation_price": float(r),
            "gap": float(abs(r - s)),
            "risk_term": float(risk_term),
        },
        "limit_orders": {
            "ask_price": float(ask_price),
            "bid_price": float(bid_price),
            "delta_a": float(delta_a),
            "delta_b": float(delta_b),
            "delta_a_bps": float(delta_a_bps),
            "delta_b_bps": float(delta_b_bps),
            "delta_a_percent": (delta_a / s) * 100.0,
            "delta_b_percent": (delta_b / s) * 100.0,
            "raw_ask_price": float(s + raw_delta_a),
            "raw_bid_price": float(s - raw_delta_b),
            "pre_tick_ask_price": float(pre_tick_ask_price),
            "pre_tick_bid_price": float(pre_tick_bid_price),
            "raw_delta_a": float(raw_delta_a),
            "raw_delta_b": float(raw_delta_b),
            "raw_delta_a_bps": float(raw_delta_a_bps),
            "raw_delta_b_bps": float(raw_delta_b_bps),
            "effective_quote_center": float((ask_price + bid_price) / 2.0),
            "effective_spread": float(ask_price - bid_price),
        },
    }

    if warnings:
        result["warnings"] = warnings

    if avg_backtest_pnl is not None:
        result["backtest_performance"] = {
            "avg_pnl": float(avg_backtest_pnl),
            "total_buys": int(total_buys),
            "total_sells": int(total_sells),
            "avg_buys_per_period": float(avg_buys_per_period),
            "avg_sells_per_period": float(avg_sells_per_period),
            "total_trades": int(total_buys + total_sells),
        }

    return result



def build_summary_text(results: dict, periods: list, df=None, minutes_window=None) -> str:
    """Build a formatted summary of the calculated parameters."""
    if not results or 'market_data' not in results:
        resolved_window = minutes_window
        if resolved_window is None and results:
            resolved_window = results.get('current_state', {}).get('minutes_window', 5)
        if resolved_window is None:
            resolved_window = 5

        lines = ["", "=" * 80, "Insufficient data for robust parameter estimation.", ""]
        if df is not None and not df.empty:
            lines.append(f"  - Data points available: {len(df)}")
            lines.append(f"  - Time range: {df.index.min()} to {df.index.max()}")
            lines.append(
                f"  - Analysis periods formed: {len(periods)} "
                f"(requires at least 2 periods of {resolved_window} minutes each for backtesting)"
            )
        lines.append("=" * 80)
        return "\n".join(lines)

    lines = [f"\n{'=' * 80}", f"AVELLANEDA-STOIKOV PARAMETERS - {results['ticker']}", "=" * 80]

    resolved_window = results.get('current_state', {}).get('minutes_window', 5)
    num_periods = len(periods)
    lines.append("Analysis Window:")
    lines.append(f"  Period length: {resolved_window} minutes")
    lines.append(f"  Number of periods analyzed: {num_periods}")
    if df is not None and not df.empty:
        lines.append(f"  Data range: {df.index.min()} to {df.index.max()}")
    lines.append("")

    lines.append("Market Data:")
    lines.append(f"  Mid Price: ${results['market_data']['mid_price']:,.4f}")

    garch_sigma = results['market_data'].get('garch_sigma')
    rolling_sigma = results['market_data'].get('rolling_sigma')
    final_sigma = results['market_data']['sigma']
    sigma_price = results['market_data'].get('sigma_price')
    sigma_is_return_vol = bool(results['market_data'].get('sigma_is_return_vol', True))
    tick_size = results['market_data'].get('tick_size')

    garch_str = f"{garch_sigma:.6f}" if garch_sigma is not None and pd.notna(garch_sigma) else "N/A"
    rolling_str = f"{rolling_sigma:.6f}" if rolling_sigma is not None and pd.notna(rolling_sigma) else "N/A"
    picked_garch = garch_sigma is not None and pd.notna(garch_sigma) and np.isclose(final_sigma, garch_sigma)
    picked_rolling = rolling_sigma is not None and pd.notna(rolling_sigma) and np.isclose(final_sigma, rolling_sigma)

    lines.append(f"  GARCH Volatility:   {garch_str} {'<- Picked' if picked_garch else ''}")
    lines.append(f"  Rolling Volatility: {rolling_str} {'<- Picked' if picked_rolling else ''}")
    lines.append(f"  Final Volatility (sigma): {final_sigma:.6f}")
    if sigma_price is not None:
        sigma_label = "price vol used in formula" if sigma_is_return_vol else "sigma used in formula"
        lines.append(f"  Effective {sigma_label}: {sigma_price:.6f}")
    if tick_size is not None:
        lines.append(f"  Tick Size: {tick_size}")
    lines.append("")

    lines.append(
        f"  Intensity (Buy/Ask Side):  A={results['market_data']['A_buy']:.4f}, "
        f"k={results['market_data']['k_buy']:.6f}"
    )
    lines.append(
        f"  Intensity (Sell/Bid Side): A={results['market_data']['A_sell']:.4f}, "
        f"k={results['market_data']['k_sell']:.6f}"
    )
    lines.append("")

    lines.append("Optimal Parameters:")
    lines.append(f"  Risk Aversion (gamma): {results['optimal_parameters']['gamma']:.6f}")
    lines.append(f"  Time Horizon (days): {results['optimal_parameters']['time_horizon_days']:.4f}")

    if 'backtest_performance' in results:
        bt_perf = results['backtest_performance']
        lines.append("")
        lines.append(f"Backtest Performance (last {results['current_state']['ma_window']} periods):")
        lines.append(f"  Avg PnL: ${bt_perf['avg_pnl']:.4f}")
        lines.append(f"  Total Trades: {bt_perf['total_trades']} ({bt_perf['total_buys']} buys, {bt_perf['total_sells']} sells)")
        lines.append(
            f"  Avg Trades/Period: {bt_perf['avg_buys_per_period']:.1f} buys, "
            f"{bt_perf['avg_sells_per_period']:.1f} sells"
        )

    lines.append("")
    lines.append(f"Calculated Prices (for q={results['current_state']['inventory']}):")
    lines.append(f"  Reservation Price: ${results['calculated_values']['reservation_price']:.4f}")
    spread_limits_bps = normalize_spread_limits_bps(results.get("spread_limits_bps"))
    lines.append(
        f"  Configured Spread Guardrails: {spread_limits_bps['min']:.2f} to {spread_limits_bps['max']:.2f} bps"
    )

    mid_price = results['market_data']['mid_price']
    ask_price = results['limit_orders']['ask_price']
    bid_price = results['limit_orders']['bid_price']
    ask_spread_bps = ((ask_price - mid_price) / mid_price) * 10000
    bid_spread_bps = ((mid_price - bid_price) / mid_price) * 10000
    quote_center = results['limit_orders'].get('effective_quote_center')

    lines.append(f"  Ask Price: ${ask_price:.4f} ({ask_spread_bps:.2f} bps)")
    lines.append(f"  Bid Price: ${bid_price:.4f} ({bid_spread_bps:.2f} bps)")
    if quote_center is not None and not np.isclose(quote_center, results['calculated_values']['reservation_price']):
        lines.append(f"  Effective Quote Center: ${quote_center:.4f}")

    warnings = results.get("warnings", [])
    if warnings:
        lines.append("")
        lines.append("Warnings:")
        for warning in warnings:
            lines.append(f"  {warning}")
    lines.append("")
    lines.append("=" * 80)
    return "\n".join(lines)



def save_results(results: dict, ticker: str) -> bool:
    """Persist the computed params when they pass validation."""
    return save_avellaneda_params_atomic(results, ticker)



def get_continuous_recent_data(raw_df, processed_df, max_gap_seconds):
    """
    Extract the most recent continuous block of data.
    Works backwards from the most recent timestamp and stops at the first gap > max_gap_seconds.
    Also checks for gaps between the current time and the latest data point.
    """
    if raw_df.empty:
        return raw_df, processed_df

    raw_sorted = raw_df.sort_index(ascending=False)

    latest_time = raw_sorted.index[0]
    now_utc = pd.Timestamp.utcnow().replace(tzinfo=None)
    time_since_update = (now_utc - latest_time).total_seconds()

    if time_since_update > max_gap_seconds:
        print(f"[WARNING] Data is stale! Last update was {time_since_update:.0f}s ago (Limit: {max_gap_seconds}s)")
        print(f"  Latest data timestamp: {latest_time} UTC")
        print(f"  Current system time:   {now_utc} UTC")
        print("  Continuing with available data, but be aware it may not be live.\n")

    time_diffs = raw_sorted.index.to_series().diff(-1).abs().dt.total_seconds()
    gaps = time_diffs[time_diffs > max_gap_seconds]

    if len(gaps) == 0:
        print(f"[OK] Data is continuous with no internal gaps > {max_gap_seconds}s")
        return raw_df, processed_df

    first_gap_idx = gaps.index[0]
    cutoff_time = first_gap_idx
    continuous_raw = raw_df[raw_df.index >= cutoff_time]
    continuous_processed = processed_df[processed_df.index >= cutoff_time]

    discarded_pct = (len(raw_df) - len(continuous_raw)) / len(raw_df) * 100
    gap_size = gaps.iloc[0]

    print(f"[WARNING] Gap detected: {gap_size:.0f}s at {cutoff_time}")
    print(f"[OK] Using continuous data from {continuous_raw.index.min()} to {continuous_raw.index.max()}")
    print(f"  Discarded {discarded_pct:.1f}% of older data due to time gap\n")

    return continuous_raw, continuous_processed



def main():
    """Main execution hub for the parameter calculation."""
    config = load_config()
    config_params = config['avellaneda_calculation']

    args = parse_arguments()
    ticker = normalize_symbol_base(args.ticker)
    window_minutes = args.minutes
    ma_window = get_ma_window(window_minutes, config)
    recent_param_periods = config_params['recent_param_periods']
    max_gap_seconds = config_params['max_gap_seconds']
    inventory = safe_float(config_params.get('inventory', 0.0), default=0.0)
    sigma_is_return_vol = bool(config_params.get('sigma_is_return_vol', True))
    snap_quotes_to_tick = bool(config_params.get('snap_quotes_to_tick', True))
    lookback_periods = recent_param_periods + ma_window + 4
    lookback_seconds = (lookback_periods * window_minutes * 60) + max_gap_seconds

    try:
        raw_ob_df, processed_ob_df = load_and_process_orderbook_data(ticker, lookback_seconds=lookback_seconds)
        trades_csv_path, resolved_trade_symbol = resolve_trades_csv_path(ticker)
        trades_df = load_trades_data(str(trades_csv_path))
    except (FileNotFoundError, ValueError) as e:
        print(f"Error loading data: {e}. Exiting.")
        sys.exit(1)

    if resolved_trade_symbol:
        print(f"Using local trades data for {resolved_trade_symbol}.")

    print("\n" + "=" * 80)
    print("Checking data continuity...")
    raw_ob_df, processed_ob_df = get_continuous_recent_data(raw_ob_df, processed_ob_df, max_gap_seconds)

    if not processed_ob_df.empty:
        min_time = processed_ob_df.index.min()
        max_time = processed_ob_df.index.max()
        original_trades = len(trades_df)
        trades_df = trades_df[(trades_df.index >= min_time) & (trades_df.index <= max_time)]
        print(f"[OK] Filtered trades to continuous time range: {len(trades_df)}/{original_trades} trades kept")
    print("=" * 80)

    freq_str = f'{window_minutes}min'
    grouper = pd.Grouper(freq=freq_str)
    group_sizes = processed_ob_df['mid_price'].groupby(grouper).count()

    completeness_threshold = config_params['data_completeness_threshold']
    min_samples = int(window_minutes * 60 * completeness_threshold)
    complete_groups = group_sizes[group_sizes >= min_samples]
    list_of_periods = complete_groups.index.tolist()

    if not list_of_periods:
        print(build_summary_text(None, [], df=raw_ob_df, minutes_window=window_minutes))
        sys.exit()

    calc_periods = list_of_periods[-min(len(list_of_periods), recent_param_periods + ma_window):]
    sigma_list, garch_sigma_list, rolling_sigma_list = calculate_volatility(
        processed_ob_df,
        window_minutes,
        freq_str,
        periods=calc_periods,
    )

    tick_size = get_fallback_tick_size(ticker)
    delta_list = np.arange(tick_size / 2.0, 50.0 * tick_size, tick_size / 2.0)
    buy_trades = trades_df[trades_df['side'] == 'buy']
    sell_trades = trades_df[trades_df['side'] == 'sell']
    A_buys, k_buys, A_sells, k_sells = calculate_intensity_params(
        calc_periods,
        window_minutes,
        buy_trades,
        sell_trades,
        delta_list,
        processed_ob_df,
    )

    A_buys = sanitize_series(A_buys, positive_only=True)
    k_buys = sanitize_series(k_buys, positive_only=True)
    A_sells = sanitize_series(A_sells, positive_only=True)
    k_sells = sanitize_series(k_sells, positive_only=True)

    if len(calc_periods) <= 1:
        print(build_summary_text(None, calc_periods, df=raw_ob_df, minutes_window=window_minutes))
        sys.exit()

    def avg_lists(l1, l2):
        return [(a + b) / 2 if pd.notna(a) and pd.notna(b) else (a if pd.notna(a) else b) for a, b in zip(l1, l2)]

    Alist = avg_lists(A_buys, A_sells)
    klist = avg_lists(k_buys, k_sells)

    fixed_gamma = config_params.get('fixed_gamma', None)
    gammalist, Tlist, pnl_list, buy_count_list, sell_count_list = optimize_params(
        calc_periods,
        sigma_list,
        Alist,
        klist,
        window_minutes,
        ma_window,
        processed_ob_df,
        buy_trades,
        sell_trades,
        fixed_gamma=fixed_gamma,
    )

    gamma = trailing_mean(gammalist, window=ma_window, non_negative_only=True)
    T_h = trailing_mean(Tlist, window=ma_window, non_negative_only=True)
    A_buy = trailing_mean(A_buys[-ma_window - 1:-1], window=ma_window, positive_only=True)
    k_buy = trailing_mean(k_buys[-ma_window - 1:-1], window=ma_window, positive_only=True)
    A_sell = trailing_mean(A_sells[-ma_window - 1:-1], window=ma_window, positive_only=True)
    k_sell = trailing_mean(k_sells[-ma_window - 1:-1], window=ma_window, positive_only=True)

    if pd.isna(A_buy):
        A_buy = A_sell
    if pd.isna(k_buy):
        k_buy = k_sell
    if pd.isna(A_sell):
        A_sell = A_buy
    if pd.isna(k_sell):
        k_sell = k_buy

    if pd.isna(A_buy):
        A_buy = 0.0
        print("[WARNING] Buy/ask A estimate was unavailable; storing 0.0 for diagnostics only.")
    if pd.isna(A_sell):
        A_sell = 0.0
        print("[WARNING] Sell/bid A estimate was unavailable; storing 0.0 for diagnostics only.")

    sigma = last_valid_value(sigma_list, non_negative_only=True)
    garch_sigma = last_valid_value(garch_sigma_list)
    rolling_sigma = last_valid_value(rolling_sigma_list)
    avg_backtest_pnl = trailing_mean(pnl_list, window=ma_window) if pnl_list else None
    if avg_backtest_pnl is not None and pd.isna(avg_backtest_pnl):
        avg_backtest_pnl = None
    total_buys = int(np.nansum(pd.Series(buy_count_list).tail(ma_window))) if buy_count_list else 0
    total_sells = int(np.nansum(pd.Series(sell_count_list).tail(ma_window))) if sell_count_list else 0
    avg_buys_per_period = total_buys / ma_window if ma_window > 0 else 0
    avg_sells_per_period = total_sells / ma_window if ma_window > 0 else 0

    invalid_params = validate_quote_inputs(
        processed_ob_df['mid_price'].iloc[-1],
        gamma,
        sigma,
        T_h,
        k_buy,
        k_sell,
    )
    if invalid_params:
        print("Failed to calculate one or more parameters. Exiting.")
        for message in invalid_params:
            print(f"  - {message}")
        sys.exit(1)

    results = calculate_final_quotes(
        ticker,
        gamma,
        sigma,
        A_buy,
        k_buy,
        A_sell,
        k_sell,
        T_h,
        processed_ob_df,
        ma_window,
        window_minutes,
        garch_sigma,
        rolling_sigma,
        config_params.get("spread_limits_bps"),
        avg_backtest_pnl,
        total_buys,
        total_sells,
        avg_buys_per_period,
        avg_sells_per_period,
        tick_size=tick_size,
        inventory=inventory,
        sigma_is_return_vol=sigma_is_return_vol,
        snap_quotes_to_tick=snap_quotes_to_tick,
    )
    print(build_summary_text(results, calc_periods, df=processed_ob_df))

    if save_results(results, ticker):
        print(f"Results saved to: params/avellaneda_parameters_{ticker}.json")
    else:
        print("Invalid params calculated, previous file was not updated.")


if __name__ == "__main__":
    main()
