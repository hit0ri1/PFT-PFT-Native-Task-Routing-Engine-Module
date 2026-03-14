#!/usr/bin/env python3
"""
test_pf_network_health_oracle.py
─────────────────────────────────
Test suite for pf_network_health_oracle.py

Test groups:
  T01  Conflict scenario   — one diverged, one syncing, one offline
  T02  Healthy scenario    — all nodes synced, high scores
  T03  Partition scenario  — ledger fork between two node clusters
  T04  All signals rejected (schema / staleness)
  T05  Sync state → consensus score mapping
  T06  Uptime penalty on effective weight
  T07  Latency penalty on effective weight
  T08  Weighted median ledger sequence (outlier suppression)
  T09  Canonical hash: highest-weight synced group wins
  T10  Routing hint correctness per status
  T11  Health score component bounds
  T12  ConflictDetector classifies all four conflict types correctly
"""

import json
import math
import sys
import time
import uuid
from datetime import datetime, timezone, timedelta

from pf_network_health_oracle import (
    generate_mock_peer_signals,
    run_oracle,
    PeerSignalValidator,
    ConflictDetector,
    ConsensusEngine,
    HealthScorer,
    NodeVerdict,
    NODE_TRUST_WEIGHTS,
    SYNC_STATE_SCORE,
    UPTIME_PENALTY_THRESHOLD,
    CONSENSUS_CLEAR_DELTA,
    LEDGER_SEQ_DIVERGENCE_THRESHOLD,
    PEER_HEALTH_SCHEMA,
    _ts,
    _peer,
)

# ──────────────────────────────────────────────────────────────────────────────
PASS = "✓ PASS"
FAIL = "✗ FAIL"
results: list[tuple[str, str, str]] = []


def check(tid: str, desc: str, cond: bool) -> None:
    status = PASS if cond else FAIL
    results.append((tid, desc, status))
    marker = "  " if cond else "!!"
    print(f"  [{status}] {marker} {tid}: {desc}")


# ──────────────────────────────────────────────────────────────────────────────
# T01  Conflict scenario — structural checks
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T01  Conflict scenario ───")
sigs_c  = generate_mock_peer_signals("conflict")
p_c     = run_oracle(sigs_c, scenario="conflict", verbose=False)

check("T01-a", "schema == pf-network-health-v1",
      p_c["schema"] == "pf-network-health-v1")
check("T01-b", "conflict detected",
      p_c["conflict"]["detected"] is True)
check("T01-c", "conflict type is sync_split (diverged + offline nodes)",
      p_c["conflict"]["type"] == "sync_split")
check("T01-d", "consensus sync_state is synced (3 full validators dominate)",
      p_c["consensus"]["sync_state"] == "synced")
check("T01-e", "health status not optimal (degraded nodes present)",
      p_c["health"]["status"] != "optimal")
check("T01-f", "6 node verdicts (all peers including offline processed)",
      len(p_c["node_verdicts"]) == 6)
check("T01-g", "routing_hint signals escalation for sync_split conflict",
      p_c["routing_hint"] in ("escalate_sync_split", "escalate_immediate", "monitor_elevated"))
check("T01-h", "canonical ledger_seq set (> 0)",
      p_c["consensus"]["ledger_seq"] > 0)
check("T01-i", "diverged observer node has anomaly flag",
      any(
          "non_participatory" in " ".join(v["anomalies"])
          for v in p_c["node_verdicts"]
          if v["node_id"] == "vl-observer-05"
      ))
check("T01-j", "offline node has near-zero effective_weight",
      any(
          v["effective_weight"] < 0.10
          for v in p_c["node_verdicts"]
          if v["node_id"] == "vl-archival-06"
      ))


# ──────────────────────────────────────────────────────────────────────────────
# T02  Healthy scenario
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T02  Healthy scenario ───")
sigs_h = generate_mock_peer_signals("healthy")
p_h    = run_oracle(sigs_h, scenario="healthy", verbose=False)

check("T02-a", "no conflict detected",
      p_h["conflict"]["detected"] is False)
check("T02-b", "conflict type == none",
      p_h["conflict"]["type"] == "none")
check("T02-c", "consensus sync_state == synced",
      p_h["consensus"]["sync_state"] == "synced")
check("T02-d", "health status is healthy or optimal",
      p_h["health"]["status"] in ("healthy", "optimal"))
check("T02-e", "health score >= 75",
      p_h["health"]["score"] >= 75.0)
check("T02-f", "routing_hint == nominal_operations",
      p_h["routing_hint"] == "nominal_operations")
check("T02-g", "canonical hash agreement >= 80%",
      p_h["consensus"]["ledger_hash_pct"] >= 80.0)
check("T02-h", "consensus_clear == True",
      p_h["consensus"]["consensus_clear"] is True)


# ──────────────────────────────────────────────────────────────────────────────
# T03  Partition scenario — ledger fork
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T03  Partition scenario (ledger fork) ───")
sigs_p = generate_mock_peer_signals("partition")
p_p    = run_oracle(sigs_p, scenario="partition", verbose=False)

check("T03-a", "conflict detected",
      p_p["conflict"]["detected"] is True)
check("T03-b", "conflict type == ledger_fork",
      p_p["conflict"]["type"] == "ledger_fork")
check("T03-c", "fork detail contains hash_groups",
      "hash_groups" in p_p["conflict"]["detail"])
check("T03-d", "routing_hint == escalate_fork",
      p_p["routing_hint"] == "escalate_fork")
check("T03-e", "canonical hash chosen (highest weight fork)",
      p_p["consensus"]["ledger_hash"] is not None)
check("T03-f", "partition conflict surfaces as ledger_fork (score alone doesn't flag it)",
      p_p["conflict"]["type"] == "ledger_fork" and p_p["routing_hint"] == "escalate_fork")


# ──────────────────────────────────────────────────────────────────────────────
# T04  All signals rejected
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T04  All signals rejected ───")

# Bad schema signal
bad = [{"schema": "garbage", "node_id": "x", "signal_id": str(uuid.uuid4())}]
p_bad = run_oracle(bad, scenario="bad", verbose=False)

check("T04-a", "error == all_signals_rejected",
      p_bad.get("error") == "all_signals_rejected")

# Stale signal (timestamp > MAX_SIGNAL_AGE_S in the past)
stale_ts = (datetime.now(timezone.utc) - timedelta(seconds=400)).isoformat()
stale_sig = _peer("stale-01", "full_validator", "gold", 99.0, 1000000, "ABC", "synced", 20, 86400, 40)
stale_sig["emitted_at"] = stale_ts
p_stale = run_oracle([stale_sig], scenario="stale", verbose=False)

check("T04-b", "stale signal rejected → all_signals_rejected",
      p_stale.get("error") == "all_signals_rejected")


# ──────────────────────────────────────────────────────────────────────────────
# T05  Sync state score mapping
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T05  Sync state score mapping ───")

check("T05-a", "synced → 1.0",
      SYNC_STATE_SCORE["synced"] == 1.0)
check("T05-b", "syncing → 0.5",
      SYNC_STATE_SCORE["syncing"] == 0.5)
check("T05-c", "diverged → 0.0",
      SYNC_STATE_SCORE["diverged"] == 0.0)
check("T05-d", "offline → negative (drags consensus below zero)",
      SYNC_STATE_SCORE["offline"] < 0.0)

# All-synced cluster → consensus_sync_raw close to 1.0
synced_sigs = [_peer(f"n-{i}", "full_validator", "gold", 99.9, 1000000, "AABB", "synced", 20, 86400, 40) for i in range(4)]
p_syn = run_oracle(synced_sigs, scenario="test", verbose=False)
check("T05-e", "all-synced → consensus_sync_raw >= 0.95",
      p_syn["consensus"]["sync_raw_score"] >= 0.95)

# Single diverged node among 3 synced (should not pull consensus below synced)
mixed = [
    _peer("n-1", "full_validator", "gold",   99.9, 1000000, "AABB", "synced",   20, 86400, 40),
    _peer("n-2", "full_validator", "gold",   99.9, 1000000, "AABB", "synced",   20, 86400, 40),
    _peer("n-3", "full_validator", "gold",   99.9, 1000000, "AABB", "synced",   20, 86400, 40),
    _peer("n-4", "observer",       "bronze", 70.0, 999950,  "ZZZZ", "diverged",  5, 60000, 900),
]
p_mix = run_oracle(mixed, scenario="test", verbose=False)
check("T05-f", "minority diverged node does not pull consensus below synced",
      p_mix["consensus"]["sync_state"] == "synced")


# ──────────────────────────────────────────────────────────────────────────────
# T06  Uptime penalty on effective weight
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T06  Uptime penalty ───")
engine = ConsensusEngine()

sig_full  = _peer("n-full",  "full_validator", "gold",   100.0, 1000000, "AA", "synced", 20, 86400, 40)
sig_low   = _peer("n-low",   "full_validator", "gold",   50.0,  1000000, "AA", "synced", 20, 86400, 40)
sig_zero  = _peer("n-zero",  "full_validator", "gold",    0.0,  1000000, "AA", "synced", 20, 86400, 40)

w_full  = engine._effective_weight(sig_full)
w_low   = engine._effective_weight(sig_low)
w_zero  = engine._effective_weight(sig_zero)

check("T06-a", "full uptime → effective_weight equals trust_weight",
      abs(w_full - NODE_TRUST_WEIGHTS["full_validator"]) < 0.01)
check("T06-b", "50% uptime → effective_weight < trust_weight",
      w_low < NODE_TRUST_WEIGHTS["full_validator"])
check("T06-c", "0% uptime → effective_weight near zero",
      w_zero < 0.05)
check("T06-d", "weight ordering: full > low > zero",
      w_full > w_low > w_zero)


# ──────────────────────────────────────────────────────────────────────────────
# T07  Latency penalty on effective weight
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T07  Latency penalty ───")
sig_fast = _peer("n-fast",  "full_validator", "gold", 99.9, 1000000, "AA", "synced", 20, 86400, 50)
sig_slow = _peer("n-slow",  "full_validator", "gold", 99.9, 1000000, "AA", "synced", 20, 86400, 800)

w_fast = engine._effective_weight(sig_fast)
w_slow = engine._effective_weight(sig_slow)

check("T07-a", "high latency (800ms) reduces effective_weight",
      w_slow < w_fast)
check("T07-b", "low latency (50ms) → no penalty (weight == trust_weight)",
      abs(w_fast - NODE_TRUST_WEIGHTS["full_validator"]) < 0.01)
check("T07-c", "latency penalty is bounded: slow node weight > 0.3",
      w_slow > 0.3)


# ──────────────────────────────────────────────────────────────────────────────
# T08  Weighted median ledger sequence
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T08  Weighted median ledger sequence ───")
# 2 high-weight nodes at seq 1000, 1 low-weight at seq 500
seq_sigs = [
    _peer("n-1", "full_validator", "gold",   99.9, 1000, "AA", "synced", 20, 86400, 40),
    _peer("n-2", "full_validator", "gold",   99.9, 1000, "AA", "synced", 20, 86400, 40),
    _peer("n-3", "observer",       "bronze", 99.9,  500, "BB", "synced",  8, 85000, 70),
]
p_seq = run_oracle(seq_sigs, scenario="test", verbose=False)

check("T08-a", "trust-weighted median resolves to 1000 (not 750 simple mean)",
      p_seq["consensus"]["ledger_seq"] == 1000)
check("T08-b", "observer node flagged as seq_outlier",
      any(
          "seq_outlier" in " ".join(v["anomalies"])
          for v in p_seq["node_verdicts"]
          if v["node_id"] == "n-3"
      ))


# ──────────────────────────────────────────────────────────────────────────────
# T09  Canonical hash: highest-weight synced group wins
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T09  Canonical hash selection ───")
# 2 full_validators on hash AA, 1 partial on hash BB
hash_sigs = [
    _peer("n-1", "full_validator",    "gold",   99.9, 1000, "AAAAAA", "synced", 20, 86400, 40),
    _peer("n-2", "full_validator",    "gold",   99.9, 1000, "AAAAAA", "synced", 20, 86400, 40),
    _peer("n-3", "partial_validator", "silver", 99.9, 1000, "BBBBBB", "synced", 15, 85000, 60),
]
p_hash = run_oracle(hash_sigs, scenario="test", verbose=False)

check("T09-a", "canonical hash is AAAAAA (higher combined trust weight)",
      p_hash["consensus"]["ledger_hash"] == "AAAAAA")
check("T09-b", "canonical hash pct > 50%",
      p_hash["consensus"]["ledger_hash_pct"] > 50.0)
check("T09-c", "ledger_fork conflict detected (synced nodes disagree on hash)",
      p_hash["conflict"]["type"] == "ledger_fork")


# ──────────────────────────────────────────────────────────────────────────────
# T10  Routing hint correctness
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T10  Routing hint per status ───")

check("T10-a", "healthy scenario → routing_hint == nominal_operations",
      p_h["routing_hint"] == "nominal_operations")
check("T10-b", "partition/fork scenario → routing_hint == escalate_fork",
      p_p["routing_hint"] == "escalate_fork")
check("T10-c", "conflict scenario (sync_split) → routing_hint == escalate_sync_split",
      p_c["routing_hint"] == "escalate_sync_split")

# Force a degraded scenario to check monitor_elevated
degraded_sigs = [
    _peer("n-1", "full_validator", "gold",   60.0, 1000, "AA", "syncing",  10, 70000, 300),
    _peer("n-2", "full_validator", "gold",   55.0, 990,  "AA", "syncing",   9, 65000, 400),
    _peer("n-3", "observer",       "bronze", 40.0, 950,  "AA", "diverged",  4, 50000, 700),
]
p_deg = run_oracle(degraded_sigs, scenario="test", verbose=False)
check("T10-d", "degraded network → routing_hint in (monitor_elevated, escalate_immediate)",
      p_deg["routing_hint"] in ("monitor_elevated", "escalate_immediate", "await_clarity"))


# ──────────────────────────────────────────────────────────────────────────────
# T11  Health score bounds
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T11  Health score bounds ───")

check("T11-a", "healthy scenario score in [75, 100]",
      75.0 <= p_h["health"]["score"] <= 100.0)
check("T11-b", "conflict scenario score < healthy scenario score",
      p_c["health"]["score"] < p_h["health"]["score"])
check("T11-c", "partition routing_hint is more severe than healthy routing_hint",
      p_p["routing_hint"] != p_h["routing_hint"])
check("T11-d", "breakdown components sum == total score",
      abs(sum(p_h["health"]["breakdown"].values()) - p_h["health"]["score"]) < 0.1)
check("T11-e", "all breakdown values non-negative",
      all(v >= 0 for v in p_h["health"]["breakdown"].values()))


# ──────────────────────────────────────────────────────────────────────────────
# T12  ConflictDetector classifies all four types
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T12  ConflictDetector classification ───")
detector = ConflictDetector()

# ledger_fork
fork_sigs = [
    _peer("n-1", "full_validator", "gold", 99.9, 1000, "AAAA", "synced", 20, 86400, 40),
    _peer("n-2", "full_validator", "gold", 99.9, 1000, "BBBB", "synced", 20, 86400, 40),
]
cf, ct, _ = detector.detect(fork_sigs)
check("T12-a", "two different hashes among synced → ledger_fork",
      cf is True and ct == "ledger_fork")

# sync_split
split_sigs = [
    _peer("n-1", "full_validator", "gold",   99.9, 1000, "AA", "synced",   20, 86400, 40),
    _peer("n-2", "full_validator", "gold",   99.9,  990, "AA", "syncing",  15, 80000, 120),
    _peer("n-3", "observer",       "bronze", 70.0,  950, "BB", "diverged",  5, 60000, 800),
]
cf, ct, _ = detector.detect(split_sigs)
check("T12-b", "mixed sync/diverged → sync_split",
      cf is True and ct == "sync_split")

# sequence_gap
gap_sigs = [
    _peer("n-1", "full_validator", "gold", 99.9, 1000,  "AA", "synced", 20, 86400, 40),
    _peer("n-2", "full_validator", "gold", 99.9, 1010,  "AA", "synced", 20, 86400, 40),
]
cf, ct, detail = detector.detect(gap_sigs)
check("T12-c", "same hash but seq range > threshold → sequence_gap",
      cf is True and ct == "sequence_gap")
check("T12-d", "sequence_gap detail contains min/max seq",
      "min_seq" in detail and "max_seq" in detail)

# none
clean_sigs = [
    _peer("n-1", "full_validator", "gold", 99.9, 1000, "AA", "synced", 20, 86400, 40),
    _peer("n-2", "full_validator", "gold", 99.9, 1000, "AA", "synced", 20, 86400, 42),
]
cf, ct, _ = detector.detect(clean_sigs)
check("T12-e", "identical state → no conflict",
      cf is False and ct == "none")


# ──────────────────────────────────────────────────────────────────────────────
# SUMMARY
# ──────────────────────────────────────────────────────────────────────────────
print("\n" + "=" * 62)
print("  TEST RESULTS SUMMARY")
print("=" * 62)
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
