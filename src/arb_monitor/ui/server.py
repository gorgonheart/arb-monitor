"""Read-only FastAPI web console and downstream REST handoff API."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse

from arb_monitor.mapping.builder import load_mapping_parquet
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.ui.templates import render_console_html


def _load_snapshot(data_dir: Path) -> HandoffCycleSnapshot | None:
    snapshot_path = Path(data_dir) / "handoff" / "latest_candidates.json"
    if not snapshot_path.exists():
        return None
    try:
        return HandoffCycleSnapshot.model_validate_json(
            snapshot_path.read_text(encoding="utf-8")
        )
    except Exception:
        return None


def create_console_app(
    data_dir: Path,
    repo: DuckDBRepository | None = None,
) -> FastAPI:
    """Create the read-only FastAPI Web Console & REST API over local artifacts."""
    resolved_dir = Path(data_dir)
    repository = repo or DuckDBRepository(base_dir=resolved_dir)

    app = FastAPI(
        title="arb-monitor Phase 2 Console",
        version="2.0.0",
        description="Read-only multi-hop arbitrage intelligence and trial-execution handoff API.",
    )

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        return HTMLResponse(content=render_console_html(), status_code=200)

    @app.get("/api/v1/status")
    async def get_status() -> dict[str, Any]:
        snap = _load_snapshot(resolved_dir)
        if snap is None:
            return {
                "status": "cold_start",
                "data_dir": str(resolved_dir),
                "cycle_ts": None,
                "cycle_duration_s": 0.0,
                "active_hub_count": 0,
                "total_candidates": 0,
                "tier_counts": {},
                "is_discovery_cycle": False,
                "stage1_noise_pools_filtered": 0,
                "edge_cache_hit_rate": 0.0,
                "collector_error_count": 0,
                "wallet_verified_by_venue": {},
                "stage_timings_s": {},
                "health_status": {},
            }
        return {
            "status": "ready",
            "data_dir": str(resolved_dir),
            "cycle_ts": snap.cycle_ts.isoformat(),
            "cycle_duration_s": snap.cycle_duration_s,
            "active_hub_count": snap.active_hub_count,
            "total_candidates": snap.total_candidates,
            "tier_counts": snap.tier_counts,
            "is_discovery_cycle": snap.is_discovery_cycle,
            "stage1_noise_pools_filtered": snap.stage1_noise_pools_filtered,
            "edge_cache_hit_rate": snap.edge_cache_hit_rate,
            "collector_error_count": snap.collector_error_count,
            "wallet_verified_by_venue": snap.wallet_verified_by_venue,
            "stage_timings_s": snap.stage_timings_s,
            "health_status": snap.health_status,
        }

    @app.get("/api/v1/candidates/top")
    async def get_top_candidates(
        tiers: str = Query(default="TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST"),
        min_score: float = Query(default=0.0, ge=0.0),
        limit: int = Query(default=10, ge=1, le=200),
    ) -> dict[str, Any]:
        snap = _load_snapshot(resolved_dir)
        if snap is None:
            return {"cycle_ts": None, "candidates": []}

        allowed_tiers = {t.strip() for t in tiers.split(",") if t.strip()}
        source = snap.all_candidates if snap.all_candidates else snap.top_candidates
        filtered = [
            pkt
            for pkt in source
            if (not allowed_tiers or pkt.handoff_tier in allowed_tiers)
            and pkt.actionability_score >= min_score
        ]
        filtered.sort(key=lambda p: (p.rank, -p.actionability_score))
        return {
            "cycle_ts": snap.cycle_ts.isoformat(),
            "candidates": [pkt.model_dump(mode="json") for pkt in filtered[:limit]],
        }

    @app.get("/api/v1/candidates/all")
    async def get_all_candidates() -> dict[str, Any]:
        snap = _load_snapshot(resolved_dir)
        if snap is None:
            return {"cycle_ts": None, "candidates": []}
        return {
            "cycle_ts": snap.cycle_ts.isoformat(),
            "candidates": [pkt.model_dump(mode="json") for pkt in snap.all_candidates],
        }

    @app.get("/api/v1/anomalies/recent")
    async def get_recent_anomalies(limit: int = Query(default=100, ge=1, le=1000)) -> dict[str, Any]:
        df = repository.query_verified_anomalies(limit=limit)
        rows = df.to_dicts()
        for row in rows:
            ts_val = row.get("ts")
            if hasattr(ts_val, "isoformat"):
                row["ts"] = ts_val.isoformat()
        return {"count": len(rows), "anomalies": rows}

    @app.get("/api/v1/mappings/summary")
    async def get_mappings_summary() -> dict[str, Any]:
        mapping_path = resolved_dir / "mapping" / "asset_mapping.parquet"
        if not mapping_path.exists():
            return {
                "total_mappings": 0,
                "verified_wallet_mappings": 0,
                "by_venue": {},
                "by_chain": {},
            }

        mappings = load_mapping_parquet(mapping_path)
        by_venue: dict[str, dict[str, int]] = {}
        by_chain: dict[str, dict[str, int]] = {}
        verified_count = 0

        for m in mappings:
            if m.wallet_status_verified:
                verified_count += 1
            v_stats = by_venue.setdefault(
                m.venue_name,
                {"total": 0, "verified": 0, "deposit_enabled": 0, "withdraw_enabled": 0},
            )
            v_stats["total"] += 1
            if m.wallet_status_verified:
                v_stats["verified"] += 1
            if m.deposit_enabled:
                v_stats["deposit_enabled"] += 1
            if m.withdraw_enabled:
                v_stats["withdraw_enabled"] += 1

            c_stats = by_chain.setdefault(
                m.chain_id,
                {"total": 0, "verified": 0},
            )
            c_stats["total"] += 1
            if m.wallet_status_verified:
                c_stats["verified"] += 1

        return {
            "total_mappings": len(mappings),
            "verified_wallet_mappings": verified_count,
            "by_venue": by_venue,
            "by_chain": by_chain,
        }

    return app
