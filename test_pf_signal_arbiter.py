#!/usr/bin/env python3
"""
test_pf_signal_arbiter.py
─────────────────────────
Test suite for pf_signal_arbiter.py

Covers:
  T01  Happy path — 5 signals, 1 clear winner
  T02  Confidence floor — all signals rejected
  T03  Tie / near-tie — routing_hint should be 'escalate'
  T04  Single valid signal — degenerate consensus
  T05  Action split conflict detection
  T06  Protocol divergence detection
  T07  Allocation spread conflict detection
  T08  Schema validation rejection
  T09  Weighted score ordering (trust weights applied correctly)
  T10  Consensus BPS is trust-weighted average (not simple mean)

Run:
  python test_pf_signal_arbiter.py
"""

import json
import math
import sys
import uuid
from datetime import datetime, timezone

# ── import the module under test ──────────────────────────────────────────────
from pf_signal_arbiter import (
    arbitrate,
    generate_mock_signals,
    CONFIDENCE_FLOOR,
    CLEAR_WINNER_DELTA,
    AGENT_TRUST_WEIGHTS,
    _score_signal,
    _detect_conflict,
    _weighted_vote,
    _ts,
)

# ──────────────────────────────────────────────────────────────────────────────
PASS = "✓ PASS"
FAIL = "✗ FAIL"
results: list[tuple[str, str, str]] = []


def check(test_id: str, description: str, condition: bool) -> None:
    status = PASS if condition else FAIL
    results.append((test_id, description, status))
    marker = "  " if condition else "!!"
    print(f"  [{status}] {marker} {test_id}: {description}")


def _sig(
    agent_id="ag-01",
    agent_class="yield_sentinel",
    action="rotate_yield",
    protocol="pendle",
    bps=3000,
    confidence=0.80,
    priority=3,
) -> dict:
    return {
        "schema": "pf-signal-v1",
        "signal_id": str(uuid.uuid4()),
        "emitted_at": _ts(),
        "agent_id": agent_id,
        "agent_class": agent_class,
        "action": action,
        "target_protocol": protocol,
        "allocation_bps": bps,
        "confidence": confidence,
        "priority": priority,
        "rationale": "test signal",
        "metadata": {},
    }


# ──────────────────────────────────────────────────────────────────────────────
# T01  Happy path
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T01  Happy path (5 mock signals) ───")
signals = generate_mock_signals()
result  = arbitrate(signals)

check("T01-a", "schema == pf-consensus-action-v1",
      result["schema"] == "pf-consensus-action-v1")
check("T01-b", "signal_count == 4 (1 filtered for low conf)",
      result["signal_count"] == 4)
check("T01-c", "winning_action == rotate_yield",
      result["winning_action"] == "rotate_yield")
check("T01-d", "winning_protocol == pendle",
      result["winning_protocol"] == "pendle")
check("T01-e", "conflict_detected == True",
      result["conflict_detected"] is True)
check("T01-f", "conflict_type is not 'none'",
      result["conflict_type"] != "none")
check("T01-g", "dissenting_agents non-empty (validator dissents)",
      len(result["dissenting_agents"]) > 0)
check("T01-h", "consensus_confidence in (0, 1]",
      0 < result["consensus_confidence"] <= 1.0)
check("T01-i", "score_table has 4 entries",
      len(result["score_table"]) == 4)
check("T01-j", "diagnostics.rejected_count == 1",
      result["diagnostics"]["rejected_count"] == 1)
check("T01-k", "payload_forward.schema == pf-task-v1",
      result["payload_forward"]["schema"] == "pf-task-v1")


# ──────────────────────────────────────────────────────────────────────────────
# T02  All signals below confidence floor
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T02  All signals below confidence floor ───")
low_sigs = [
    _sig(agent_id=f"ag-{i}", confidence=0.10) for i in range(3)
]
r2 = arbitrate(low_sigs)

check("T02-a", "error == all_signals_rejected",
      r2.get("error") == "all_signals_rejected")
check("T02-b", "signal_count == 0",
      r2.get("signal_count") == 0)
check("T02-c", "diagnostics.rejected_count == 3",
      r2["diagnostics"]["rejected_count"] == 3)


# ──────────────────────────────────────────────────────────────────────────────
# T03  Near-tie → routing_hint == escalate
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T03  Near-tie → escalate ───")
tie_sigs = [
    _sig("ag-a", "yield_sentinel", "rotate_yield",       "pendle", 3000, 0.70, 3),
    _sig("ag-b", "yield_sentinel", "increase_allocation", "morpho", 3000, 0.70, 3),
]
r3 = arbitrate(tie_sigs)

check("T03-a", "routing_hint == escalate (scores are equal)",
      r3["routing_hint"] == "escalate")
check("T03-b", "conflict_detected == True",
      r3["conflict_detected"] is True)


# ──────────────────────────────────────────────────────────────────────────────
# T04  Single valid signal — degenerate consensus
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T04  Single valid signal ───")
r4 = arbitrate([_sig("ag-solo", confidence=0.90, bps=2000)])

check("T04-a", "signal_count == 1",
      r4["signal_count"] == 1)
check("T04-b", "no conflict (single agent)",
      r4["conflict_detected"] is False and r4["conflict_type"] == "none")
check("T04-c", "consensus_allocation_bps == 2000",
      r4["consensus_allocation_bps"] == 2000)
check("T04-d", "dissenting_agents is empty",
      r4["dissenting_agents"] == [])


# ──────────────────────────────────────────────────────────────────────────────
# T05  Action split detection
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T05  Action split conflict ───")
split_sigs = [
    _sig("ag-1", action="rotate_yield",        protocol="pendle", confidence=0.75),
    _sig("ag-2", action="increase_allocation", protocol="pendle", confidence=0.75),
]
conflict5, ctype5 = _detect_conflict(split_sigs)

check("T05-a", "conflict_detected == True",
      conflict5 is True)
check("T05-b", "conflict_type == action_split",
      ctype5 == "action_split")


# ──────────────────────────────────────────────────────────────────────────────
# T06  Protocol divergence detection
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T06  Protocol divergence conflict ───")
proto_sigs = [
    _sig("ag-1", action="rotate_yield", protocol="pendle", confidence=0.75),
    _sig("ag-2", action="rotate_yield", protocol="morpho", confidence=0.75),
]
conflict6, ctype6 = _detect_conflict(proto_sigs)

check("T06-a", "conflict_detected == True",
      conflict6 is True)
check("T06-b", "conflict_type == protocol_divergence",
      ctype6 == "protocol_divergence")


# ──────────────────────────────────────────────────────────────────────────────
# T07  Allocation spread conflict detection
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T07  Allocation spread conflict ───")
spread_sigs = [
    _sig("ag-1", action="rotate_yield", protocol="pendle", bps=1000, confidence=0.75),
    _sig("ag-2", action="rotate_yield", protocol="pendle", bps=6500, confidence=0.75),
]
conflict7, ctype7 = _detect_conflict(spread_sigs)

check("T07-a", "conflict_detected == True (spread >= 500 bps threshold)",
      conflict7 is True)
check("T07-b", "conflict_type == allocation_spread",
      ctype7 == "allocation_spread")


# ──────────────────────────────────────────────────────────────────────────────
# T08  Schema validation rejection
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T08  Schema validation ───")
bad_schema_sig = dict(_sig("ag-bad"), schema="pf-garbage-v0")
valid_sig      = _sig("ag-good", confidence=0.80)
r8 = arbitrate([bad_schema_sig, valid_sig])

check("T08-a", "bad-schema signal rejected, valid accepted",
      r8["signal_count"] == 1)
check("T08-b", "rejected_count includes bad-schema signal",
      r8["diagnostics"]["rejected_count"] >= 1)
check("T08-c", "arbiter still produces consensus from valid signal",
      r8["winning_action"] is not None)


# ──────────────────────────────────────────────────────────────────────────────
# T09  Trust weight ordering
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T09  Trust weight ordering ───")
# yield_sentinel (1.40) should outscore external (0.75) at equal conf/priority/bps
ys_sig  = _sig("ys",  "yield_sentinel", confidence=0.70, priority=3, bps=3000)
ext_sig = _sig("ext", "external",       confidence=0.70, priority=3, bps=3000)
raw_ys  = _score_signal(ys_sig)
raw_ext = _score_signal(ext_sig)

check("T09-a", "raw scores equal before weight application",
      abs(raw_ys - raw_ext) < 1e-9)

weighted_ys  = raw_ys  * AGENT_TRUST_WEIGHTS["yield_sentinel"]
weighted_ext = raw_ext * AGENT_TRUST_WEIGHTS["external"]

check("T09-b", "yield_sentinel weighted score > external at equal raw score",
      weighted_ys > weighted_ext)
check("T09-c", "weight ratio == 1.40/0.75 ≈ 1.867",
      abs((weighted_ys / weighted_ext) - (1.40 / 0.75)) < 0.001)


# ──────────────────────────────────────────────────────────────────────────────
# T10  Consensus BPS is trust-weighted average
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T10  Consensus BPS is trust-weighted average ───")
sigs10 = [
    _sig("ag-ys",  "yield_sentinel", bps=4000, confidence=0.80, priority=3),
    _sig("ag-ext", "external",       bps=2000, confidence=0.80, priority=3),
]
r10 = arbitrate(sigs10)

w_ys  = AGENT_TRUST_WEIGHTS["yield_sentinel"]  # 1.40
w_ext = AGENT_TRUST_WEIGHTS["external"]         # 0.75
expected_bps = int(round((4000 * w_ys + 2000 * w_ext) / (w_ys + w_ext)))

check("T10-a", f"consensus_bps == trust-weighted avg ({expected_bps} bps)",
      r10["consensus_allocation_bps"] == expected_bps)


# ──────────────────────────────────────────────────────────────────────────────
# RESULTS SUMMARY
# ──────────────────────────────────────────────────────────────────────────────
print("\n" + "=" * 60)
print("  TEST RESULTS SUMMARY")
print("=" * 60)
passed = sum(1 for _, _, s in results if "PASS" in s)
failed = sum(1 for _, _, s in results if "FAIL" in s)
total  = len(results)
print(f"  {passed}/{total} tests passed  |  {failed} failed")

if failed:
    print("\n  FAILURES:")
    for tid, desc, status in results:
        if "FAIL" in status:
            print(f"    {tid}: {desc}")
    print()
    sys.exit(1)
else:
    print("\n  All tests passed ✓")
    sys.exit(0)
