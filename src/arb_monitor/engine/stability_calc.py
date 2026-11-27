"""Pure rolling-window persistence, OLS decay slope, and bilateral turnover checks."""

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from arb_monitor.models.analysis import StabilityMetrics


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _utc_minute_bucket(ts: datetime) -> datetime:
    """Truncate timestamp to whole UTC minute."""
    return _ensure_utc(ts).replace(second=0, microsecond=0)


def compute_stability_metrics(
    spread_series: Sequence[tuple[datetime, float]],
    now_ts: datetime,
    buy_vol_15m_usd: float,
    sell_vol_15m_usd: float,
    optimal_size_usd: float,
    coarse_threshold_pct: float = 0.15,
    observed_buckets: Sequence[datetime] | None = None,
    max_cycle_gap_s: float = 180.0,
) -> StabilityMetrics:
    """Compute consecutive spread duration, 10m OLS decay slope, and sell-turnover warning."""
    normalized_series = [(_ensure_utc(ts), spread_pct) for ts, spread_pct in spread_series]
    bucket_map: dict[datetime, float] = {}
    for ts, spread_pct in sorted(normalized_series, key=lambda item: item[0]):
        bucket_map[_utc_minute_bucket(ts)] = spread_pct

    now_bucket = _utc_minute_bucket(now_ts)

    consecutive_duration_min = 0
    if observed_buckets is None:
        cursor = now_bucket
        while cursor in bucket_map and bucket_map[cursor] >= coarse_threshold_pct:
            consecutive_duration_min += 1
            cursor -= timedelta(minutes=1)
    else:
        obs_set = {
            _utc_minute_bucket(ts)
            for ts in observed_buckets
            if _utc_minute_bucket(ts) <= now_bucket
        }
        if now_bucket in bucket_map:
            obs_set.add(now_bucket)
        obs_sorted = sorted(obs_set)
        prev_bucket = now_bucket
        for bucket in reversed(obs_sorted):
            if (prev_bucket - bucket).total_seconds() > max_cycle_gap_s:
                break
            val = bucket_map.get(bucket)
            if val is None or val < coarse_threshold_pct:
                break
            consecutive_duration_min += 1
            prev_bucket = bucket

    window_start = now_bucket - timedelta(minutes=10)
    window_points = [
        ((bucket - window_start).total_seconds() / 60.0, value)
        for bucket, value in sorted(bucket_map.items())
        if window_start <= bucket <= now_bucket
    ]

    if len(window_points) < 2:
        decay_slope_10m = 0.0
    else:
        n = float(len(window_points))
        t_mean = sum(t for t, _ in window_points) / n
        y_mean = sum(y for _, y in window_points) / n
        denom = sum((t - t_mean) ** 2 for t, _ in window_points)
        if denom == 0.0:
            decay_slope_10m = 0.0
        else:
            decay_slope_10m = sum((t - t_mean) * (y - y_mean) for t, y in window_points) / denom

    low_sell_turnover_warning = bool(
        optimal_size_usd > 0.0 and sell_vol_15m_usd < optimal_size_usd
    )

    return StabilityMetrics(
        consecutive_duration_min=consecutive_duration_min,
        decay_slope_10m=decay_slope_10m,
        bilateral_turnover_15m_usd=(buy_vol_15m_usd, sell_vol_15m_usd),
        low_sell_turnover_warning=low_sell_turnover_warning,
    )
