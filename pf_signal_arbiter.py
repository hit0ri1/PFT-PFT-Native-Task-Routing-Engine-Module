#!/usr/bin/env python3
"""
pf_signal_arbiter.py
────────────────────
Post Fiat Protocol — Multi-Agent Signal Arbiter v1.0
Bridges: Task Node Signal Consumer ↔ Hive Mind Coordinator

Ingests mock JSON signals from multiple simulated agents, resolves conflicts
via a weighted decision matrix, and emits a final `pf-consensus-action-v1`
payload consumable by downstream routing.

Run modes
  --simulate        Run once against mock data, print consensus JSON, exit
  --daemon          Poll the inbound signal queue on a fixed interval (live stub)
  --watch FILE      Tail a .jsonl file and arb new lines as they arrive

INTEGRATION STUB markers indicate live Signal Marketplace connection points.
All third-party I/O is mocked pending testnet activation.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import uuid
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any

# ──────────────────────────────────────────────────────────────────────────────
# § 1  SCHEMA DEFINITIONS
# ──────────────────────────────────────────────────────────────────────────────

# Schema: inbound agent signal
# Compatible with pf-signal-v1 produced by Yield Sentinel / Hive Mind
INBOUND_SIGNAL_SCHEMA = {
    "schema": "pf-signal-v1",
    "signal_id": "<uuid>",
    "emitted_at": "<iso8601>",
    "agent_id": "<str>",
    "agent_class": "<yield_sentinel|hive_mind|validator_health|external>",
    "action": "<str>",          # e.g. "increase_allocation", "rotate_yield"
    "target_protocol": "<str>", # e.g. "pendle", "morpho", "maple", "hlp"
    "allocation_bps": "<int>",  # basis points 0-10000
    "confidence": "<float>",    # 0.0–1.0
    "priority": "<int>",        # 1 (low) – 5 (critical)
    "rationale": "<str>",
    "metadata": {}
}

# Schema: consensus action output  (pf-consensus-action-v1)
CONSENSUS_ACTION_SCHEMA = {
    "schema": "pf-consensus-action-v1",
    "consensus_id": "<uuid>",
    "produced_at": "<iso8601>",
    "arbiter_version": "1.0.0",
    "resolution_method": "<weighted_matrix|majority|confidence_threshold>",
    "signal_count": "<int>",
    "participating_agents": ["<agent_id>"],
    "winning_action": "<str>",
    "winning_protocol": "<str>",
    "consensus_allocation_bps": "<int>",
    "consensus_confidence": "<float>",
    "conflict_detected": "<bool>",
    "conflict_type": "<action_split|allocation_spread|protocol_divergence|none>",
    "dissenting_agents": ["<agent_id>"],
    "score_table": [
        {
            "agent_id": "<str>",
            "action": "<str>",
            "raw_score": "<float>",
            "weight": "<float>",
            "weighted_score": "<float>"
        }
    ],
    "routing_hint": "<task_node|hive_mind|hold|escalate>",
    "payload_forward": {},        # downstream-ready sub-payload
    "diagnostics": {}
}


# ──────────────────────────────────────────────────────────────────────────────
# § 2  AGENT REGISTRY  — trust weights per agent class
# ──────────────────────────────────────────────────────────────────────────────

AGENT_TRUST_WEIGHTS: dict[str, float] = {
    "yield_sentinel":    1.40,   # primary on-chain observer
    "hive_mind":         1.25,   # coordinator intelligence layer
    "validator_health":  1.10,   # UNL health signal
    "external":          0.75,   # unverified external feed
    "unknown":           0.50,
}

# Hard confidence floor — signals below this are discarded before arbitration
CONFIDENCE_FLOOR: float = 0.35

# Allocation spread (bps) above which a conflict is flagged
ALLOCATION_CONFLICT_SPREAD_BPS: int = 500

# Minimum weighted score delta to declare a clear winner (vs escalate)
CLEAR_WINNER_DELTA: float = 0.08


# ──────────────────────────────────────────────────────────────────────────────
# § 3  MOCK INTAKE  — simulated agent signals
# ──────────────────────────────────────────────────────────────────────────────

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_mock_signals() -> list[dict[str, Any]]:
    """
    Emit 5 distinct inbound signals from 5 simulated agents.
    Three agents cluster toward 'rotate_yield → pendle' but disagree on
    allocation size; one dissents toward 'increase_allocation → morpho';
    one carries low confidence and should be filtered.
    """
    signals = [
        # ── Agent A: Yield Sentinel — strong conviction, pendle rotate
        {
            "schema": "pf-signal-v1",
            "signal_id": str(uuid.uuid4()),
            "emitted_at": _ts(),
            "agent_id": "ys-node-01",
            "agent_class": "yield_sentinel",
            "action": "rotate_yield",
            "target_protocol": "pendle",
            "allocation_bps": 3800,
            "confidence": 0.87,
            "priority": 4,
            "rationale": "Pendle PT-stETH APY widened +220bps vs 7-day MA; reallocation optimal.",
            "metadata": {"source_pool": "hlp", "detected_spread_bps": 220}
        },
        # ── Agent B: Hive Mind — agrees on rotate/pendle, lower bps
        {
            "schema": "pf-signal-v1",
            "signal_id": str(uuid.uuid4()),
            "emitted_at": _ts(),
            "agent_id": "hm-coord-02",
            "agent_class": "hive_mind",
            "action": "rotate_yield",
            "target_protocol": "pendle",
            "allocation_bps": 3200,
            "confidence": 0.79,
            "priority": 3,
            "rationale": "Signal convergence across 4 sentinel nodes favors Pendle rotation.",
            "metadata": {"quorum_nodes": 4, "quorum_threshold": 3}
        },
        # ── Agent C: External feed — same action, aggressive bps, medium conf
        {
            "schema": "pf-signal-v1",
            "signal_id": str(uuid.uuid4()),
            "emitted_at": _ts(),
            "agent_id": "ext-feed-07",
            "agent_class": "external",
            "action": "rotate_yield",
            "target_protocol": "pendle",
            "allocation_bps": 4500,
            "confidence": 0.61,
            "priority": 2,
            "rationale": "External quant model: Pendle implied yield 14.2% vs 9.8% Morpho.",
            "metadata": {"model": "quant-v2", "latency_ms": 312}
        },
        # ── Agent D: Validator Health — dissents, prefers morpho stability
        {
            "schema": "pf-signal-v1",
            "signal_id": str(uuid.uuid4()),
            "emitted_at": _ts(),
            "agent_id": "vh-monitor-03",
            "agent_class": "validator_health",
            "action": "increase_allocation",
            "target_protocol": "morpho",
            "allocation_bps": 2500,
            "confidence": 0.71,
            "priority": 3,
            "rationale": "UNL health degraded 12%; risk-adjusted return favors stable Morpho.",
            "metadata": {"unl_health_pct": 88, "risk_flag": "moderate"}
        },
        # ── Agent E: Yield Sentinel secondary — low confidence, should be dropped
        {
            "schema": "pf-signal-v1",
            "signal_id": str(uuid.uuid4()),
            "emitted_at": _ts(),
            "agent_id": "ys-node-09",
            "agent_class": "yield_sentinel",
            "action": "rotate_yield",
            "target_protocol": "maple",
            "allocation_bps": 1800,
            "confidence": 0.28,   # below CONFIDENCE_FLOOR → will be discarded
            "priority": 1,
            "rationale": "Weak maple signal, stale feed data.",
            "metadata": {"feed_age_s": 420}
        },
    ]
    return signals


# ──────────────────────────────────────────────────────────────────────────────
# § 4  ARBITRATION ENGINE
# ──────────────────────────────────────────────────────────────────────────────

def _action_key(signal: dict) -> str:
    """Canonical conflict key: action + protocol."""
    return f"{signal['action']}::{signal['target_protocol']}"


def _score_signal(signal: dict) -> float:
    """
    Raw signal score before trust weighting.

    score = confidence × log2(1 + priority) × allocation_normalised
    - confidence    : 0.0–1.0 direct
    - priority      : 1–5, log-compressed so priority-5 is ~2.32× priority-1
    - allocation_n  : bps / 10000, soft factor to reward committed sizing
    """
    confidence    = float(signal.get("confidence", 0))
    priority      = float(signal.get("priority", 1))
    allocation_n  = min(float(signal.get("allocation_bps", 0)) / 10_000, 1.0)
    return confidence * math.log2(1.0 + priority) * (0.5 + 0.5 * allocation_n)


def _detect_conflict(signals: list[dict]) -> tuple[bool, str]:
    """
    Inspect filtered signals for conflict type.

    Returns (conflict_detected, conflict_type):
      action_split         — majority of signals disagree on action
      allocation_spread    — same action but bps range > threshold
      protocol_divergence  — same action class, different protocols
      none
    """
    actions    = [_action_key(s) for s in signals]
    unique_ak  = set(actions)

    # same action key — only possible conflict is allocation spread
    if len(unique_ak) == 1:
        bps_vals = [s["allocation_bps"] for s in signals]
        if (max(bps_vals) - min(bps_vals)) >= ALLOCATION_CONFLICT_SPREAD_BPS:
            return True, "allocation_spread"
        return False, "none"

    # multiple action keys — classify the split type
    action_verbs = [s["action"] for s in signals]
    unique_verbs = set(action_verbs)

    if len(unique_verbs) > 1:
        return True, "action_split"

    # same verb, different protocols
    protocols = [s["target_protocol"] for s in signals]
    if len(set(protocols)) > 1:
        return True, "protocol_divergence"

    # same verb + same protocol but different action keys shouldn't happen;
    # fall back to allocation spread check
    bps_vals = [s["allocation_bps"] for s in signals]
    if (max(bps_vals) - min(bps_vals)) >= ALLOCATION_CONFLICT_SPREAD_BPS:
        return True, "allocation_spread"

    return False, "none"


def _weighted_vote(signals: list[dict]) -> dict[str, Any]:
    """
    Build score table and return winner via weighted matrix.

    Per signal:
      weighted_score = raw_score × trust_weight(agent_class)

    Group by action_key, sum weighted scores. Winner = highest group total.
    If delta between top two groups < CLEAR_WINNER_DELTA → routing_hint=escalate.
    """
    score_table = []
    group_scores: dict[str, float] = {}
    group_members: dict[str, list[str]] = {}
    group_bps: dict[str, list[int]] = {}

    for s in signals:
        ak           = _action_key(s)
        trust_w      = AGENT_TRUST_WEIGHTS.get(s.get("agent_class", "unknown"), 0.5)
        raw          = _score_signal(s)
        weighted     = raw * trust_w

        score_table.append({
            "agent_id":       s["agent_id"],
            "agent_class":    s["agent_class"],
            "action_key":     ak,
            "raw_score":      round(raw, 5),
            "trust_weight":   trust_w,
            "weighted_score": round(weighted, 5),
            "confidence":     s["confidence"],
            "allocation_bps": s["allocation_bps"],
        })

        group_scores[ak]   = group_scores.get(ak, 0.0) + weighted
        group_members.setdefault(ak, []).append(s["agent_id"])
        group_bps.setdefault(ak, []).append(s["allocation_bps"])

    # Rank groups
    ranked = sorted(group_scores.items(), key=lambda x: x[1], reverse=True)
    winner_ak, winner_score = ranked[0]
    runner_ak, runner_score = ranked[1] if len(ranked) > 1 else (winner_ak, 0.0)

    delta = winner_score - runner_score
    routing_hint = "task_node" if delta >= CLEAR_WINNER_DELTA else "escalate"

    winner_action, winner_protocol = winner_ak.split("::")

    # Consensus allocation: weighted average within winning group
    winner_bps_list = group_bps[winner_ak]
    winner_signals  = [s for s in signals if _action_key(s) == winner_ak]
    total_w = sum(
        AGENT_TRUST_WEIGHTS.get(s.get("agent_class","unknown"), 0.5) for s in winner_signals
    )
    consensus_bps = int(round(
        sum(
            s["allocation_bps"] * AGENT_TRUST_WEIGHTS.get(s.get("agent_class","unknown"), 0.5)
            for s in winner_signals
        ) / total_w
    ))

    # Consensus confidence: geometric mean of winner group confidences
    confs = [s["confidence"] for s in winner_signals]
    consensus_conf = round(math.exp(sum(math.log(c) for c in confs) / len(confs)), 4)

    # Dissenting agents: those NOT in winner group
    dissenting = [s["agent_id"] for s in signals if _action_key(s) != winner_ak]

    return {
        "winner_action":    winner_action,
        "winner_protocol":  winner_protocol,
        "winner_ak":        winner_ak,
        "winner_score":     round(winner_score, 5),
        "runner_score":     round(runner_score, 5),
        "score_delta":      round(delta, 5),
        "consensus_bps":    consensus_bps,
        "consensus_conf":   consensus_conf,
        "routing_hint":     routing_hint,
        "score_table":      score_table,
        "dissenting":       dissenting,
        "group_scores":     {k: round(v, 5) for k, v in group_scores.items()},
    }


def arbitrate(raw_signals: list[dict]) -> dict[str, Any]:
    """
    Full arbitration pipeline.

    1. Schema-validate and filter by confidence floor
    2. Detect conflict type
    3. Run weighted vote
    4. Emit pf-consensus-action-v1 payload
    """
    # ── Step 1: filter
    accepted, rejected = [], []
    for s in raw_signals:
        if s.get("schema") != "pf-signal-v1":
            rejected.append({"signal_id": s.get("signal_id"), "reason": "bad_schema"})
            continue
        conf = float(s.get("confidence", 0))
        if conf < CONFIDENCE_FLOOR:
            rejected.append({
                "signal_id": s.get("signal_id"),
                "agent_id":  s.get("agent_id"),
                "reason":    f"confidence {conf:.2f} < floor {CONFIDENCE_FLOOR}"
            })
            continue
        accepted.append(s)

    if not accepted:
        return {
            "schema": "pf-consensus-action-v1",
            "consensus_id":   str(uuid.uuid4()),
            "produced_at":    _ts(),
            "arbiter_version": "1.0.0",
            "resolution_method": "none",
            "signal_count":   0,
            "error":          "all_signals_rejected",
            "diagnostics":    {"rejected_count": len(rejected), "rejected": rejected},
        }

    # ── Step 2: detect conflict
    conflict, conflict_type = _detect_conflict(accepted)

    # ── Step 3: weighted vote
    result = _weighted_vote(accepted)

    # ── Step 4: build payload
    # INTEGRATION STUB — replace payload_forward with live Task Node envelope
    payload_forward = {
        "schema":          "pf-task-v1",
        "task_id":         str(uuid.uuid4()),
        "action":          result["winner_action"],
        "target_protocol": result["winner_protocol"],
        "allocation_bps":  result["consensus_bps"],
        "confidence":      result["consensus_conf"],
        "source":          "arbiter",
        "stub":            True,   # INTEGRATION STUB
    }

    consensus = {
        "schema":                "pf-consensus-action-v1",
        "consensus_id":          str(uuid.uuid4()),
        "produced_at":           _ts(),
        "arbiter_version":       "1.0.0",
        "resolution_method":     "weighted_matrix",
        "signal_count":          len(accepted),
        "participating_agents":  [s["agent_id"] for s in accepted],
        "winning_action":        result["winner_action"],
        "winning_protocol":      result["winner_protocol"],
        "consensus_allocation_bps": result["consensus_bps"],
        "consensus_confidence":  result["consensus_conf"],
        "conflict_detected":     conflict,
        "conflict_type":         conflict_type,
        "dissenting_agents":     result["dissenting"],
        "score_table":           result["score_table"],
        "routing_hint":          result["routing_hint"],
        "payload_forward":       payload_forward,
        "diagnostics": {
            "raw_signal_count":   len(raw_signals),
            "accepted_count":     len(accepted),
            "rejected_count":     len(rejected),
            "rejected_details":   rejected,
            "group_scores":       result["group_scores"],
            "winner_score":       result["winner_score"],
            "runner_up_score":    result["runner_score"],
            "score_delta":        result["score_delta"],
            "clear_winner_delta": CLEAR_WINNER_DELTA,
            "confidence_floor":   CONFIDENCE_FLOOR,
        }
    }
    return consensus


# ──────────────────────────────────────────────────────────────────────────────
# § 5  WATCH MODE  — tail a .jsonl file
# ──────────────────────────────────────────────────────────────────────────────

def _watch_file(path: str, poll_interval: float = 1.0) -> None:
    """
    Tail a .jsonl file. Each complete line is treated as one inbound signal.
    When >= 2 signals accumulate without a flush marker ('---'), arbitrate.
    INTEGRATION STUB — in production, replace with Signal Marketplace WebSocket.
    """
    print(f"[arbiter] watch mode — tailing {path}  (Ctrl-C to stop)", flush=True)
    buffer: list[dict] = []
    with open(path, "r") as fh:
        fh.seek(0, 2)  # seek to end
        while True:
            line = fh.readline()
            if not line:
                time.sleep(poll_interval)
                continue
            line = line.strip()
            if not line:
                continue
            if line == "---":
                if buffer:
                    result = arbitrate(buffer)
                    print(json.dumps(result, indent=2))
                    buffer.clear()
                continue
            try:
                sig = json.loads(line)
                buffer.append(sig)
            except json.JSONDecodeError as e:
                print(f"[arbiter] bad JSON on line: {e}", file=sys.stderr)


# ──────────────────────────────────────────────────────────────────────────────
# § 6  DAEMON MODE  — poll queue stub
# ──────────────────────────────────────────────────────────────────────────────

def _daemon_loop(poll_interval: int = 10) -> None:
    """
    INTEGRATION STUB — replace _fetch_from_marketplace() with live SDK call.
    Polls a mock signal queue every `poll_interval` seconds.
    """
    print(f"[arbiter] daemon mode — polling every {poll_interval}s  (Ctrl-C to stop)")
    iteration = 0
    while True:
        iteration += 1
        # INTEGRATION STUB: signals = marketplace_client.fetch_pending()
        signals = generate_mock_signals()
        print(f"\n[arbiter] iteration {iteration} — received {len(signals)} signals")
        result = arbitrate(signals)
        print(json.dumps(result, indent=2))
        time.sleep(poll_interval)


# ──────────────────────────────────────────────────────────────────────────────
# § 7  SIMULATE MODE  — single-shot test run
# ──────────────────────────────────────────────────────────────────────────────

def _run_simulate() -> None:
    signals = generate_mock_signals()

    print("=" * 72)
    print("  POST FIAT SIGNAL ARBITER  —  SIMULATE MODE")
    print("=" * 72)
    print(f"\n[intake] {len(signals)} mock signals generated:\n")
    for s in signals:
        flag = "⚠ LOW CONF" if s["confidence"] < CONFIDENCE_FLOOR else "✓"
        print(
            f"  {flag}  {s['agent_id']:<18}  "
            f"{s['action']:<22}  {s['target_protocol']:<8}  "
            f"{s['allocation_bps']:>5} bps  "
            f"conf={s['confidence']:.2f}  pri={s['priority']}"
        )

    print("\n" + "─" * 72)
    print("[arbiter] running arbitration …\n")

    result = arbitrate(signals)

    print("[arbiter] CONSENSUS ACTION OUTPUT (pf-consensus-action-v1):\n")
    print(json.dumps(result, indent=2))

    print("\n" + "─" * 72)
    print("[arbiter] SUMMARY")
    print(f"  Resolution method   : {result['resolution_method']}")
    print(f"  Signals accepted    : {result['diagnostics']['accepted_count']} / "
          f"{result['diagnostics']['raw_signal_count']}")
    print(f"  Conflict detected   : {result['conflict_detected']}  ({result['conflict_type']})")
    print(f"  Winning action      : {result['winning_action']} → {result['winning_protocol']}")
    print(f"  Consensus alloc     : {result['consensus_allocation_bps']} bps")
    print(f"  Consensus conf      : {result['consensus_confidence']:.4f}")
    print(f"  Routing hint        : {result['routing_hint']}")
    print(f"  Dissenting agents   : {result['dissenting_agents']}")
    print(f"  Score delta         : {result['diagnostics']['score_delta']:.5f}  "
          f"(clear-winner threshold = {CLEAR_WINNER_DELTA})")
    print("=" * 72)


# ──────────────────────────────────────────────────────────────────────────────
# § 8  CLI ENTRYPOINT
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pf_signal_arbiter",
        description="Post Fiat Multi-Agent Signal Arbiter"
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--simulate", action="store_true",
                       help="Run once against mock data and print consensus JSON")
    group.add_argument("--daemon",   action="store_true",
                       help="Poll mock signal queue in a loop (INTEGRATION STUB)")
    group.add_argument("--watch",    metavar="FILE",
                       help="Tail a .jsonl file and arb signals as they arrive")
    args = parser.parse_args()

    if args.daemon:
        _daemon_loop()
    elif args.watch:
        _watch_file(args.watch)
    else:
        # default: --simulate
        _run_simulate()


if __name__ == "__main__":
    main()
