from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.pipeline import FixturePipelineFactory

REPO_ROOT = Path(__file__).resolve().parents[2]
PROD_CONFIG_PATH = REPO_ROOT / "config" / "profiles" / "production.example.yaml"

# Token contract addresses used in the deterministic offline black-swan bundle
SOL_MINT = "So11111111111111111111111111111111111111112"
POPCAT_MINT = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr"
LUNA_ETH = "0x1111111111111111111111111111111111111111"
PAUS_BSC = "0x2222222222222222222222222222222222222222"
HNYP_BSC = "0x3333333333333333333333333333333333333333"
SLOWB_BASE = "0x4444444444444444444444444444444444444441"
SLOWB_ARB = "0x4444444444444444444444444444444444444442"
APPLX_BSC = "0x5555555555555555555555555555555555555555"
RIVER_BASE = "0x6666666666666666666666666666666666666666"


def _build_black_swan_bundle() -> dict:
    """Construct a 3-frame deterministic offline bundle exercising S1-S5 under 20% production config."""
    # Frame timestamps: 3 consecutive 1-minute cycles
    ts_list = [
        "2026-12-01T12:00:00+00:00",
        "2026-12-01T12:01:00+00:00",
        "2026-12-01T12:02:00+00:00",
    ]
    # S2 LUNA: monotonic DEX crash (1.00 -> 0.70 -> 0.50) while CEX narrows faster -> negative decay slope
    luna_dex_prices = [1.00, 0.70, 0.50]
    luna_cex_prices = [1.60, 1.02, 0.68]
    # S5 RIVER: thin-pool V-shaped flash bounce (0.9891 -> 0.5584 -> 0.7891) on $60k pool (<$100k exempt)
    river_dex_prices = [0.9891, 0.5584, 0.7891]

    frames = []
    for idx, ts in enumerate(ts_list):
        frames.append(
            {
                "ts": ts,
                "cex_tickers": {
                    "binance": {
                        "SOL/USDT": {"last": 150.0, "bid": 149.95, "ask": 150.0, "quoteVolume": 80_000_000.0},
                        "POPCAT/USDT": {"last": 0.68, "bid": 0.678, "ask": 0.680, "quoteVolume": 2_500_000.0},
                        "LUNA/USDT": {
                            "last": luna_cex_prices[idx],
                            "bid": luna_cex_prices[idx] * 0.998,
                            "ask": luna_cex_prices[idx],
                            "quoteVolume": 2_000_000.0,
                        },
                        "PAUS/USDT": {"last": 1.38, "bid": 1.38, "ask": 1.385, "quoteVolume": 1_000_000.0},
                        "HNYP/USDT": {"last": 1.38, "bid": 1.38, "ask": 1.385, "quoteVolume": 1_000_000.0},
                        "RIVER/USDT": {"last": 1.08, "bid": 1.08, "ask": 1.085, "quoteVolume": 500_000.0},
                    },
                    "okx": {
                        "SLOWB/USDT": {"last": 1.35, "bid": 1.35, "ask": 1.355, "quoteVolume": 600_000.0},
                    },
                    "gate": {
                        "APPLX/USDT": {"last": 60.0, "bid": 59.95, "ask": 60.0, "quoteVolume": 300_000.0},
                    },
                    "mexc": {
                        "APPLX/USDT": {"last": 480.0, "bid": 480.0, "ask": 481.0, "quoteVolume": 300_000.0},
                    },
                },
                "dexscreener_pairs": {
                    "solana": [
                        {
                            "chainId": "solana",
                            "dexId": "raydium",
                            "pairAddress": "RAYSOL01",
                            "baseToken": {"address": SOL_MINT, "symbol": "SOL"},
                            "priceUsd": "150.0",
                            "liquidity": {"usd": 10_000_000.0},
                            "volume": {"h24": 50_000_000.0, "h1": 2_000_000.0},
                        },
                        {
                            "chainId": "solana",
                            "dexId": "raydium",
                            "pairAddress": "RAYPOPCAT01",
                            "baseToken": {"address": POPCAT_MINT, "symbol": "POPCAT"},
                            "priceUsd": "0.50",
                            "liquidity": {"usd": 350_000.0},
                            "volume": {"h24": 1_200_000.0, "h1": 80_000.0},
                        },
                    ],
                    "ethereum": [
                        {
                            "chainId": "ethereum",
                            "dexId": "uniswap",
                            "pairAddress": "0xLunaUniPool",
                            "baseToken": {"address": LUNA_ETH, "symbol": "LUNA"},
                            "priceUsd": str(luna_dex_prices[idx]),
                            "liquidity": {"usd": 80_000.0},
                            "volume": {"h24": 500_000.0, "h1": 40_000.0},
                        }
                    ],
                    "bsc": [
                        {
                            "chainId": "bsc",
                            "dexId": "pancakeswap",
                            "pairAddress": "0xPausPool",
                            "baseToken": {"address": PAUS_BSC, "symbol": "PAUS"},
                            "priceUsd": "1.00",
                            "liquidity": {"usd": 200_000.0},
                            "volume": {"h24": 600_000.0, "h1": 30_000.0},
                        },
                        {
                            "chainId": "bsc",
                            "dexId": "pancakeswap",
                            "pairAddress": "0xHnypPool",
                            "baseToken": {"address": HNYP_BSC, "symbol": "HNYP"},
                            "priceUsd": "1.00",
                            "liquidity": {"usd": 200_000.0},
                            "volume": {"h24": 600_000.0, "h1": 30_000.0},
                        },
                    ],
                    "base": [
                        {
                            "chainId": "base",
                            "dexId": "aerodrome",
                            "pairAddress": "0xSlowbBase01",
                            "baseToken": {"address": SLOWB_BASE, "symbol": "SLOWB"},
                            "priceUsd": "1.00",
                            "liquidity": {"usd": 200_000.0},
                            "volume": {"h24": 500_000.0, "h1": 25_000.0},
                        },
                        {
                            "chainId": "base",
                            "dexId": "pancakeswap",
                            "pairAddress": "0xRiverThinPool",
                            "baseToken": {"address": RIVER_BASE, "symbol": "RIVER"},
                            "priceUsd": str(river_dex_prices[idx]),
                            "liquidity": {"usd": 60_000.0},
                            "volume": {"h24": 300_000.0, "h1": 20_000.0},
                        },
                    ],
                    "arbitrum": [],
                },
            }
        )

    clean_goplus = {
        "is_honeypot": "0",
        "transfer_pausable": "0",
        "non_transferable": "0",
        "buy_tax": "0",
        "sell_tax": "0",
        "transfer_tax": "0",
        "transfer_fee": {"current_fee_rate": "0"},
        "is_mintable": "0",
        "can_take_back_ownership": "0",
        "is_blacklisted": "0",
    }

    return {
        "metadata": {"description": "M3-B Black Swan Deterministic Replay Bundle (S1-S5)"},
        "stage0": {
            "cex_currencies": {
                "binance": {
                    "SOL": {
                        "code": "SOL",
                        "networks": {
                            "SOL": {
                                "network": "SOL",
                                "contractAddress": SOL_MINT,
                                "decimals": 9,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.005,
                                "limits": {"withdraw": {"min": 0.05}},
                            }
                        },
                    },
                    "POPCAT": {
                        "code": "POPCAT",
                        "networks": {
                            "SOL": {
                                "network": "SOL",
                                "contractAddress": POPCAT_MINT,
                                "decimals": 9,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 1.0,
                                "limits": {"withdraw": {"min": 5.0}},
                            }
                        },
                    },
                    "LUNA": {
                        "code": "LUNA",
                        "networks": {
                            "ETH": {
                                "network": "ETH",
                                "contractAddress": LUNA_ETH,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.5,
                                "limits": {"withdraw": {"min": 1.0}},
                            }
                        },
                    },
                    "PAUS": {
                        "code": "PAUS",
                        "networks": {
                            "BSC": {
                                "network": "BEP20",
                                "contractAddress": PAUS_BSC,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.5,
                                "limits": {"withdraw": {"min": 1.0}},
                            }
                        },
                    },
                    "HNYP": {
                        "code": "HNYP",
                        "networks": {
                            "BSC": {
                                "network": "BEP20",
                                "contractAddress": HNYP_BSC,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.5,
                                "limits": {"withdraw": {"min": 1.0}},
                            }
                        },
                    },
                    "RIVER": {
                        "code": "RIVER",
                        "networks": {
                            "BASE": {
                                "network": "BASE",
                                "contractAddress": RIVER_BASE,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.5,
                                "limits": {"withdraw": {"min": 1.0}},
                            }
                        },
                    },
                },
                "okx": {
                    "SLOWB": {
                        "code": "SLOWB",
                        "networks": {
                            "ARBITRUM": {
                                "network": "ARBITRUM",
                                "contractAddress": SLOWB_ARB,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.5,
                                "limits": {"withdraw": {"min": 1.0}},
                            }
                        },
                    }
                },
                "gate": {},
                "mexc": {
                    "APPLX": {
                        "code": "APPLX",
                        "networks": {
                            "BSC": {
                                "network": "BEP20",
                                "contractAddress": APPLX_BSC,
                                "decimals": 18,
                                "deposit": True,
                                "withdraw": True,
                                "fee": 0.1,
                                "limits": {"withdraw": {"min": 0.5}},
                            }
                        },
                    }
                },
            },
            "cex_venue_symbols": {
                "binance": {
                    "SOL": "SOL/USDT",
                    "POPCAT": "POPCAT/USDT",
                    "LUNA": "LUNA/USDT",
                    "PAUS": "PAUS/USDT",
                    "HNYP": "HNYP/USDT",
                    "RIVER": "RIVER/USDT",
                },
                "okx": {"SLOWB": "SLOWB/USDT"},
                "gate": {"APPLX": "APPLX/USDT"},
                "mexc": {"APPLX": "APPLX/USDT"},
            },
            "cg_coins": [
                {"id": "solana", "symbol": "sol", "name": "Solana", "platforms": {"solana": SOL_MINT}},
                {"id": "popcat", "symbol": "popcat", "name": "Popcat", "platforms": {"solana": POPCAT_MINT}},
                {"id": "terra-luna-classic", "symbol": "luna", "name": "Luna", "platforms": {"ethereum": LUNA_ETH}},
                {"id": "pausable-tok", "symbol": "paus", "name": "Pausable", "platforms": {"binance-smart-chain": PAUS_BSC}},
                {"id": "honeypot-tok", "symbol": "hnyp", "name": "Honeypot", "platforms": {"binance-smart-chain": HNYP_BSC}},
                {
                    "id": "slowbridge-tok",
                    "symbol": "slowb",
                    "name": "SlowBridge",
                    "platforms": {"base": SLOWB_BASE, "arbitrum-one": SLOWB_ARB},
                },
                {
                    "id": "apple-ondo-tokenized-stock",
                    "symbol": "applx",
                    "name": "Apple Ondo Tokenized",
                    "platforms": {"binance-smart-chain": APPLX_BSC},
                },
                {"id": "river-tok", "symbol": "river", "name": "River", "platforms": {"base": RIVER_BASE}},
            ],
            "cg_exchange_tickers": [
                {"venue_name": "gate", "base": "APPLX", "target": "USDT", "coin_id": "apple-ondo-tokenized-stock"},
            ],
            "lifi_tokens": {
                "1151111081099710": [
                    {"address": SOL_MINT, "symbol": "SOL", "decimals": 9, "name": "Wrapped SOL"},
                    {"address": POPCAT_MINT, "symbol": "POPCAT", "decimals": 9, "name": "Popcat"},
                ],
                "1": [{"address": LUNA_ETH, "symbol": "LUNA", "decimals": 18, "name": "Luna"}],
                "56": [
                    {"address": PAUS_BSC, "symbol": "PAUS", "decimals": 18, "name": "Pausable"},
                    {"address": HNYP_BSC, "symbol": "HNYP", "decimals": 18, "name": "Honeypot"},
                    {"address": APPLX_BSC, "symbol": "APPLX", "decimals": 18, "name": "Apple Ondo"},
                ],
                "8453": [
                    {"address": SLOWB_BASE, "symbol": "SLOWB", "decimals": 18, "name": "SlowBridge"},
                    {"address": RIVER_BASE, "symbol": "RIVER", "decimals": 18, "name": "River"},
                ],
                "42161": [{"address": SLOWB_ARB, "symbol": "SLOWB", "decimals": 18, "name": "SlowBridge"}],
            },
        },
        "frames": frames,
        "stage2": {
            "cex_orderbooks": {
                "binance": {
                    "SOL/USDT": {"bids": [[149.95, 500.0]], "asks": [[150.0, 500.0]]},
                    "POPCAT/USDT": {"bids": [[0.678, 50_000.0]], "asks": [[0.680, 50_000.0]]},
                    "LUNA/USDT": {"bids": [[0.68, 50_000.0]], "asks": [[0.682, 50_000.0]]},
                    "PAUS/USDT": {"bids": [[1.38, 20_000.0]], "asks": [[1.385, 20_000.0]]},
                    "HNYP/USDT": {"bids": [[1.38, 20_000.0]], "asks": [[1.385, 20_000.0]]},
                    "RIVER/USDT": {"bids": [[1.08, 20_000.0]], "asks": [[1.085, 20_000.0]]},
                },
                "okx": {"SLOWB/USDT": {"bids": [[1.35, 20_000.0]], "asks": [[1.355, 20_000.0]]}},
                "gate": {"APPLX/USDT": {"bids": [[59.95, 500.0]], "asks": [[60.0, 500.0]]}},
                "mexc": {"APPLX/USDT": {"bids": [[480.0, 200.0]], "asks": [[481.0, 200.0]]}},
            },
            "cex_vol_15m_usd": {
                "binance": {
                    "SOL/USDT": 500_000.0,
                    "POPCAT/USDT": 60_000.0,
                    "LUNA/USDT": 50_000.0,
                    "PAUS/USDT": 30_000.0,
                    "HNYP/USDT": 30_000.0,
                    "RIVER/USDT": 25_000.0,
                },
                "okx": {"SLOWB/USDT": 25_000.0},
                "gate": {"APPLX/USDT": 15_000.0},
                "mexc": {"APPLX/USDT": 15_000.0},
            },
            "dex_pair_rates": {
                f"solana:mainnet:{SOL_MINT}->{POPCAT_MINT}": {"effective_rate": 299.0, "gas_cost_usd": 0.05},
                f"solana:mainnet:EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v->{POPCAT_MINT}": {
                    "effective_rate": 1.99,
                    "gas_cost_usd": 0.05,
                },
                f"eip155:1:0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48->{LUNA_ETH}": {
                    "effective_rate": 1.99,
                    "gas_cost_usd": 1.50,
                },
                f"eip155:56:0x55d398326f99059ff775485246999027b3197955->{PAUS_BSC}": {
                    "effective_rate": 0.995,
                    "gas_cost_usd": 0.25,
                },
                f"eip155:56:0x55d398326f99059ff775485246999027b3197955->{HNYP_BSC}": {
                    "effective_rate": 0.995,
                    "gas_cost_usd": 0.25,
                },
                f"eip155:8453:0x833589fcd6edb6e08f4c7c32d4f71b54bda02913->{SLOWB_BASE}": {
                    "effective_rate": 0.995,
                    "gas_cost_usd": 0.25,
                },
                f"eip155:8453:0x833589fcd6edb6e08f4c7c32d4f71b54bda02913->{RIVER_BASE}": {
                    "effective_rate": 1.26,
                    "gas_cost_usd": 0.25,
                },
            },
            "bridge_quotes": {
                f"8453->42161:{SLOWB_BASE}->{SLOWB_ARB}": {
                    "rate": 0.996,
                    "bridge_fee_usd": 1.5,
                    "gas_cost_usd": 0.5,
                    "estimated_seconds": 1800,
                }
            },
            "goplus": {
                "solana:mainnet": {POPCAT_MINT: clean_goplus},
                "eip155:1": {LUNA_ETH: clean_goplus},
                "eip155:56": {
                    PAUS_BSC: {**clean_goplus, "transfer_pausable": "1"},
                    HNYP_BSC: {**clean_goplus, "is_honeypot": "1"},
                    APPLX_BSC: clean_goplus,
                },
                "eip155:8453": {
                    SLOWB_BASE: clean_goplus,
                    RIVER_BASE: clean_goplus,
                },
            },
        },
        "stage3": {
            "default_diligence": {
                "verdict": "HIGH_CONFIDENCE_OPPORTUNITY",
                "risk_score": 2,
                "root_cause_category": "BRIDGE_LIQUIDITY_IMBALANCE",
                "recommended_max_capital_usd": 2500.0,
                "stability_assessment": "Black-swan replay validation.",
                "red_flags": [],
                "evidence_summary": "Deterministic fixture replay.",
                "verification_checklist_for_human": ["Verify deposit/withdraw status"],
            }
        },
    }


@pytest.mark.asyncio
async def test_m3b_black_swan_replay_suite_under_production_20pct_profile(tmp_path: Path) -> None:
    """Replay S1-S5 offline under exact config/profiles/production.example.yaml (20% thresholds)."""
    bundle_path = tmp_path / "black_swan_bundle.json"
    bundle_path.write_text(json.dumps(_build_black_swan_bundle()), encoding="utf-8")

    settings = AppSettings.from_yaml(PROD_CONFIG_PATH)
    assert settings.thresholds.net_spread_pct == pytest.approx(0.20)
    assert settings.thresholds.min_dex_liquidity_usd == pytest.approx(50_000.0)
    assert settings.aggregators.enable_zerox is False

    settings.storage.data_dir = str(tmp_path / "prod_data")
    settings.scheduler.poll_interval_s = 0.01

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=bundle_path,
        repo_root=REPO_ROOT,
    )
    summaries = await pipeline.run_loop(max_cycles=3)
    await pipeline.close()

    assert len(summaries) == 3
    final = summaries[-1]
    assert final.handoff_snapshot_path is not None
    snapshot = HandoffCycleSnapshot.model_validate_json(
        Path(final.handoff_snapshot_path).read_text(encoding="utf-8")
    )

    by_cid = {}
    for pkt in snapshot.all_candidates:
        by_cid.setdefault(pkt.target_canonical_id, []).append(pkt)

    # S1: True major-CEX small-cap ~35% executable dislocation -> TIER_A_TRIAL_EXEC with capacity ladder
    s1_pkts = by_cid["popcat"]
    assert any(p.handoff_tier == "TIER_A_TRIAL_EXEC" for p in s1_pkts)
    s1_best = next(p for p in s1_pkts if p.handoff_tier == "TIER_A_TRIAL_EXEC")
    assert s1_best.wallet_status_verified is True
    assert s1_best.consecutive_duration_min >= 2
    assert s1_best.capacity is not None
    assert [s.capital_usd for s in s1_best.capacity.simulations] == [
        100.0,
        250.0,
        500.0,
        1000.0,
        2500.0,
        5000.0,
    ]
    assert len(s1_best.legs) >= 1
    assert len(s1_best.trial_legs) >= 1

    # S2: LUNA monotonic crash -> LATENCY_DECAY_RISK downgrades to TIER_B (NOT quarantined by D3!)
    s2_pkts = by_cid["terra-luna-classic"]
    assert all(p.handoff_tier != "QUARANTINED" for p in s2_pkts)
    assert all("UNSTABLE_THIN_POOL_QUOTE" not in p.risk_profile.dislocation_flags for p in s2_pkts)
    s2_decay = next(
        (p for p in s2_pkts if "LATENCY_DECAY_RISK" in p.risk_profile.execution_risk_flags),
        None,
    )
    assert s2_decay is not None
    assert s2_decay.handoff_tier == "TIER_B_AI_AUDIT_FIRST"

    # S3: TRANSFER_PAUSABLE & HONEYPOT -> hard REJECTED
    for cid, expected_flag in (("pausable-tok", "TRANSFER_PAUSABLE"), ("honeypot-tok", "HONEYPOT")):
        s3_pkts = by_cid[cid]
        assert all(p.handoff_tier == "REJECTED" for p in s3_pkts)
        assert all(p.risk_profile.hard_reject_passed is False for p in s3_pkts)
        assert any(expected_flag in p.risk_profile.hard_reject_reasons for p in s3_pkts)

    # S4: Congested cross-chain bridge (1800s > 600s) -> hard REJECTED
    s4_pkts = by_cid["slowbridge-tok"]
    assert all(p.handoff_tier == "REJECTED" for p in s4_pkts)
    assert any(
        "bridge_latency_exceeded" in p.risk_profile.hard_reject_reasons
        or "path_latency_exceeded" in p.risk_profile.hard_reject_reasons
        for p in s4_pkts
    )

    # S5: Tokenized-stock 8x unit mismatch + RIVER thin-pool V-bounce -> both QUARANTINED
    s5_stock = by_cid["apple-ondo-tokenized-stock"]
    assert any(p.handoff_tier == "QUARANTINED" for p in s5_stock)
    assert any(
        "TOKENIZED_STOCK_UNIT_MISMATCH" in p.risk_profile.dislocation_flags
        and "CORP_ACTION_SPLIT_SUSPECT" in p.risk_profile.dislocation_flags
        for p in s5_stock
    )

    s5_river = by_cid["river-tok"]
    assert all(p.handoff_tier == "QUARANTINED" for p in s5_river)
    assert all("UNSTABLE_THIN_POOL_QUOTE" in p.risk_profile.dislocation_flags for p in s5_river)


def test_m3b_s2_and_s4_exact_numeric_boundaries_under_production_profile() -> None:
    """Verify exact S2 (-0.08/min, 300s -> -0.05) and S4 total_path_latency_exceeded under production YAML."""
    settings = AppSettings.from_yaml(PROD_CONFIG_PATH)
    thresholds = settings.thresholds
    now = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)

    path = CandidatePath(
        ts=now,
        target_canonical_id="luna",
        target_symbol="LUNA",
        route_type="MULTI_HOP",
        path_signature="sig_luna_exact",
        path_summary="USDT->LUNA->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=300,
        coarse_net_spread_pct=0.35,
        raw_spread_pct=0.36,
        entry_venue="uniswap:eip155:1",
        exit_venue="binance",
        legs=[
            PathLegSpec(
                step=1,
                kind="DEX_SWAP",
                venue="uniswap",
                chain_id="eip155:1",
                pair_or_route="USDC->LUNA",
                in_asset_id="usd-coin",
                out_asset_id="luna",
                in_symbol="USDC",
                out_symbol="LUNA",
                estimated_seconds=15,
            )
        ],
    )
    cap = CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=1000.0,
                feasible=True,
                net_profit_usd=350.0,
                net_spread_pct=0.35,
            )
        ],
        optimal_size_usd=1000.0,
        max_viable_capital_usd=2500.0,
        max_single_profit_usd=350.0,
        sweet_spot_label="SMALL",
    )
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=-0.08,
        bilateral_turnover_15m_usd=(50_000.0, 40_000.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier_s2, risk_s2, proj_s2 = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=SecurityReport(chain_id="eip155:1", contract_address=LUNA_ETH),
        trigger_net_spread_pct=0.35,
        wallet_status_verified=True,
        estimated_total_duration_s=300,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=True,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert proj_s2 == pytest.approx(-0.05)
    assert "LATENCY_DECAY_RISK" in risk_s2.execution_risk_flags
    assert tier_s2 == "TIER_B_AI_AUDIT_FIRST"

    # S4 total_path_latency_exceeded hard reject
    bad_cap = CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=500.0,
                feasible=False,
                infeasible_reason="path_latency_exceeded",
            )
        ],
        optimal_size_usd=0.0,
        max_viable_capital_usd=0.0,
        max_single_profit_usd=0.0,
        sweet_spot_label="NONE",
    )
    _, _, tier_s4, risk_s4, _ = score_and_classify_candidate(
        path=path,
        capacity=bad_cap,
        stability=stab,
        security=SecurityReport(chain_id="eip155:1", contract_address=LUNA_ETH),
        trigger_net_spread_pct=0.35,
        wallet_status_verified=True,
        estimated_total_duration_s=950,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=True,
        dislocation_flags=[],
        thresholds=thresholds,
        latency_rejected_reason="path_latency_exceeded",
        infeasible_reasons=["path_latency_exceeded"],
    )
    assert tier_s4 == "REJECTED"
    assert risk_s4.hard_reject_passed is False
    assert "path_latency_exceeded" in risk_s4.hard_reject_reasons
