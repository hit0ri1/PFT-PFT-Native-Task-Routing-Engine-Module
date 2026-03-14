#!/usr/bin/env python3
"""
pf_network_health_oracle.py
───────────────────────────
Post Fiat Protocol — Network Health Oracle v1.0

Ingests pf-peer-health-v1 telemetry signals from validator peer nodes,
applies the PF weighted consensus matrix (same trust-weight architecture
as pf_signal_arbiter.py), resolves discrepancies, and emits a single
pf-network-health-v1 payload for the Hive Mind to consume.

Data flow
  pf-peer-health-v1 signals (N validator peers)
    → PeerSignalValidator   — schema checks, staleness filter
    → ConflictDetector      — classifies disagreement type
    → ConsensusEngine       — weighted matrix across sync/ledger/uptime
    → HealthScorer          — derives 0–100 network health score
    → OracleFormatter       — emits pf-network-health-v1 JSON + log

Run modes
  --simulate            Run once against mock peer data, exit
  --daemon              Re-ingest on fixed interval (INTEGRATION STUB)
  --watch FILE          Tail a .jsonl peer-signal file

INTEGRATION STUB markers indicate live UNL/telemetry connection points.
All third-party I/O is mocked pending testnet activation.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any


# ──────────────────────────────────────────────────────────────────────────────
# § 1  CONSTANTS & WEIGHT TABLES
# ──────────────────────────────────────────────────────────────────────────────

ORACLE_VERSION = "1.0.0"

# Node class trust weights (mirrors arbiter agent-class weights)
NODE_TRUST_WEIGHTS: dict[str, float] = {
    "full_validator":    1.50,   # votes on consensus; highest authority
    "partial_validator": 1.10,   # tracks ledger but limited voting weight
    "observer":          0.70,   # read-only; useful for cross-check
    "archival":          0.80,   # full history but not voting
    "unknown":           0.40,
}

# Sync state → numerical score for weighted averaging
SYNC_STATE_SCORE: dict[str, float] = {
    "synced":    1.00,
    "syncing":   0.50,
    "diverged":  0.00,
    "offline":  -0.25,   # negative — actively drags consensus down
}

# Sync state urgency (for conflict classification)
SYNC_STATE_SEVERITY: dict[str, int] = {
    "synced":   0,
    "syncing":  1,
    "diverged": 3,
    "offline":  2,
}

# Health score thresholds → status label
HEALTH_STATUS_BANDS: list[tuple[float, str]] = [
    (90.0, "optimal"),
    (75.0, "healthy"),
    (55.0, "degraded"),
    (30.0, "critical"),
    (0.0,  "failed"),
]

# Signal staleness: signals older than this (seconds) are rejected
MAX_SIGNAL_AGE_S: int = 300

# Ledger sequence divergence: nodes whose seq differs by more than this
# from the weighted median are flagged as diverged
LEDGER_SEQ_DIVERGENCE_THRESHOLD: int = 5

# Minimum peer count to consider a node well-connected
MIN_PEER_COUNT: int = 8

# Uptime below this % → node weight is halved
UPTIME_PENALTY_THRESHOLD: float = 95.0

# Score delta below which consensus is "contested" vs "clear"
CONSENSUS_CLEAR_DELTA: float = 0.15


# ──────────────────────────────────────────────────────────────────────────────
# § 2  SCHEMA REFERENCE
# ──────────────────────────────────────────────────────────────────────────────

PEER_HEALTH_SCHEMA    = "pf-peer-health-v1"
NETWORK_HEALTH_SCHEMA = "pf-network-health-v1"

"""
pf-peer-health-v1 inbound fields
  schema              : "pf-peer-health-v1"
  signal_id           : uuid
  emitted_at          : ISO-8601
  node_id             : str
  node_class          : full_validator | partial_validator | observer | archival
  trust_tier          : gold | silver | bronze
  uptime_pct          : float  0–100
  ledger_seq          : int    current validated ledger sequence
  ledger_hash         : str    last validated ledger hash (hex prefix)
  sync_state          : synced | syncing | diverged | offline
  peer_count          : int
  validated_ledgers_24h : int
  latency_ms          : int    round-trip to closest peer
  amendment_votes     : list[str]  amendment IDs this node supports
  error_flags         : list[str]  active error conditions
  metadata            : dict

pf-network-health-v1 output fields — see OracleFormatter.build_payload()
"""


# ──────────────────────────────────────────────────────────────────────────────
# § 3  MOCK PEER DATA GENERATOR
# ──────────────────────────────────────────────────────────────────────────────

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_mock_peer_signals(scenario: str = "conflict") -> list[dict[str, Any]]:
    """
    Emit peer health telemetry for 6 validator nodes across three scenarios.

      "healthy"   — all nodes synced, minor latency variance
      "conflict"  — one node diverged, one syncing, rest healthy (default)
      "partition" — network split: 3 nodes on fork A, 2 on fork B, 1 offline

    Returns a list of pf-peer-health-v1 signal dicts.
    """
    base_seq  = 9_204_820
    base_hash = "A3F9C2"

    if scenario == "healthy":
        peers = [
            _peer("vl-mainnet-01", "full_validator",    "gold",   99.98, base_seq,     base_hash, "synced",   22, 86400, 41),
            _peer("vl-mainnet-02", "full_validator",    "gold",   99.95, base_seq,     base_hash, "synced",   19, 86390, 38),
            _peer("vl-mainnet-03", "full_validator",    "gold",   99.91, base_seq,     base_hash, "synced",   25, 86400, 44),
            _peer("vl-partial-04", "partial_validator", "silver", 99.40, base_seq,     base_hash, "synced",   14, 86100, 62),
            _peer("vl-observer-05","observer",          "bronze", 98.80, base_seq,     base_hash, "synced",   11, 85900, 78),
            _peer("vl-archival-06","archival",          "silver", 99.10, base_seq - 1, base_hash, "synced",   16, 86200, 55),
        ]

    elif scenario == "partition":
        fork_a_hash = "A3F9C2"
        fork_b_hash = "D71E84"   # different hash → ledger fork
        peers = [
            # Fork A — 2 full validators, report synced on their chain
            _peer("vl-mainnet-01", "full_validator",    "gold",   99.98, base_seq,     fork_a_hash, "synced",   20, 86400, 41),
            _peer("vl-mainnet-02", "full_validator",    "gold",   99.95, base_seq,     fork_a_hash, "synced",   18, 86390, 39),
            # Fork B — 1 full + 1 partial, also report synced on their (diverged) chain
            _peer("vl-mainnet-03", "full_validator",    "gold",   97.20, base_seq,     fork_b_hash, "synced",   12, 82000, 310,
                  error_flags=["ledger_fork_detected", "hash_mismatch"]),
            _peer("vl-partial-04", "partial_validator", "silver", 96.10, base_seq,     fork_b_hash, "synced",    9, 81000, 280,
                  error_flags=["ledger_fork_detected"]),
            # Observer catching up — not yet committed to either fork
            _peer("vl-observer-05","observer",          "bronze", 88.40, base_seq - 3, fork_a_hash, "syncing",   6, 79000, 190,
                  error_flags=["peer_count_low"]),
            # Archival offline
            _peer("vl-archival-06","archival",          "silver",  0.00, 0,            "000000",    "offline",   0,     0,   0,
                  error_flags=["node_unreachable"]),
        ]

    else:  # "conflict" — default
        peers = [
            # ── 3 healthy full validators agree on seq 9_204_820 ──────────────
            _peer("vl-mainnet-01", "full_validator",    "gold",   99.98, base_seq,     base_hash, "synced",   22, 86400,  41),
            _peer("vl-mainnet-02", "full_validator",    "gold",   99.95, base_seq,     base_hash, "synced",   19, 86390,  38),
            _peer("vl-mainnet-03", "full_validator",    "gold",   99.91, base_seq + 1, base_hash, "synced",   25, 86400,  44,
                  error_flags=["seq_ahead_of_peers"]),     # slightly ahead — acceptable
            # ── partial validator lagging — syncing ──────────────────────────
            _peer("vl-partial-04", "partial_validator", "silver", 94.20, base_seq - 8, base_hash, "syncing",  10, 81200, 142,
                  error_flags=["sync_lag", "peer_count_low"]),
            # ── observer diverged — key conflict signal ───────────────────────
            _peer("vl-observer-05","observer",          "bronze", 71.50, base_seq - 42,"F2A817", "diverged",   5, 68000, 890,
                  error_flags=["ledger_fork_detected", "hash_mismatch", "peer_count_low"]),
            # ── archival node offline ────────────────────────────────────────
            _peer("vl-archival-06","archival",          "silver",  0.00, 0,            "000000", "offline",    0,     0,   0,
                  error_flags=["node_unreachable"]),
        ]

    return peers


def _peer(
    node_id:      str,
    node_class:   str,
    trust_tier:   str,
    uptime_pct:   float,
    ledger_seq:   int,
    ledger_hash:  str,
    sync_state:   str,
    peer_count:   int,
    validated_24h:int,
    latency_ms:   int,
    amendment_votes: list[str] | None = None,
    error_flags:  list[str] | None = None,
) -> dict[str, Any]:
    return {
        "schema":               PEER_HEALTH_SCHEMA,
        "signal_id":            str(uuid.uuid4()),
        "emitted_at":           _ts(),
        "node_id":              node_id,
        "node_class":           node_class,
        "trust_tier":           trust_tier,
        "uptime_pct":           uptime_pct,
        "ledger_seq":           ledger_seq,
        "ledger_hash":          ledger_hash,
        "sync_state":           sync_state,
        "peer_count":           peer_count,
        "validated_ledgers_24h":validated_24h,
        "latency_ms":           latency_ms,
        "amendment_votes":      amendment_votes or ["XLS-65", "fixNFTokenPageLinks"],
        "error_flags":          error_flags or [],
        "metadata":             {"scenario": "mock", "stub": True},
    }


# ──────────────────────────────────────────────────────────────────────────────
# § 4  PEER SIGNAL VALIDATOR (pre-filter)
# ──────────────────────────────────────────────────────────────────────────────

class PeerSignalValidator:
    """
    Schema check + staleness filter.
    Returns (accepted, rejected) lists.
    """

    REQUIRED_FIELDS = [
        "schema", "signal_id", "emitted_at", "node_id", "node_class",
        "uptime_pct", "ledger_seq", "ledger_hash", "sync_state",
        "peer_count", "validated_ledgers_24h", "latency_ms",
    ]

    def validate(
        self, signals: list[dict[str, Any]]
    ) -> tuple[list[dict], list[dict]]:
        accepted, rejected = [], []
        now = datetime.now(timezone.utc)

        for sig in signals:
            reason = self._check(sig, now)
            if reason:
                rejected.append({"node_id": sig.get("node_id", "?"),
                                  "signal_id": sig.get("signal_id", "?"),
                                  "reason": reason})
            else:
                accepted.append(sig)
        return accepted, rejected

    def _check(self, sig: dict, now: datetime) -> str | None:
        if sig.get("schema") != PEER_HEALTH_SCHEMA:
            return f"wrong_schema:{sig.get('schema')}"

        missing = [f for f in self.REQUIRED_FIELDS if f not in sig]
        if missing:
            return f"missing_fields:{missing}"

        # staleness check
        try:
            emitted = datetime.fromisoformat(sig["emitted_at"])
            # make timezone-aware if naive
            if emitted.tzinfo is None:
                emitted = emitted.replace(tzinfo=timezone.utc)
            age_s = (now - emitted).total_seconds()
            if age_s > MAX_SIGNAL_AGE_S:
                return f"stale:{age_s:.0f}s_old"
        except ValueError:
            return "bad_timestamp"

        return None


# ──────────────────────────────────────────────────────────────────────────────
# § 5  CONFLICT DETECTOR
# ──────────────────────────────────────────────────────────────────────────────

class ConflictDetector:
    """
    Inspects accepted peer signals and classifies the disagreement type.

    Conflict types (in precedence order):
      ledger_fork       — different ledger hashes among synced nodes
      sync_split        — majority synced, minority diverged/offline
      sequence_gap      — same hash but seq numbers spread > threshold
      amendment_dispute — nodes voting different amendment sets
      none
    """

    def detect(self, signals: list[dict]) -> tuple[bool, str, dict]:
        """
        Returns (conflict_detected, conflict_type, conflict_detail).
        """
        active = [s for s in signals if s["sync_state"] != "offline"]
        if not active:
            return True, "all_offline", {}

        # ── ledger fork: synced nodes disagree on hash ─────────────────────
        synced = [s for s in active if s["sync_state"] == "synced"]
        if synced:
            hashes = {s["ledger_hash"] for s in synced}
            if len(hashes) > 1:
                groups = {}
                for s in synced:
                    groups.setdefault(s["ledger_hash"], []).append(s["node_id"])
                return True, "ledger_fork", {
                    "hash_groups": groups,
                    "fork_count":  len(hashes),
                }

        # ── sync split: diverged/offline nodes among active peers ──────────
        diverged = [s for s in active if s["sync_state"] == "diverged"]
        syncing  = [s for s in active if s["sync_state"] == "syncing"]
        if diverged or syncing:
            return True, "sync_split", {
                "synced_count":   len(synced),
                "syncing_count":  len(syncing),
                "diverged_count": len(diverged),
            }

        # ── sequence gap: same hash but ledger seq spread too wide ──────────
        seqs = [s["ledger_seq"] for s in active if s["ledger_seq"] > 0]
        if seqs:
            seq_range = max(seqs) - min(seqs)
            if seq_range > LEDGER_SEQ_DIVERGENCE_THRESHOLD:
                return True, "sequence_gap", {
                    "min_seq": min(seqs),
                    "max_seq": max(seqs),
                    "range":   seq_range,
                }

        # ── amendment dispute ───────────────────────────────────────────────
        amendment_sets = {
            frozenset(s.get("amendment_votes", []))
            for s in active
        }
        if len(amendment_sets) > 1:
            return True, "amendment_dispute", {
                "distinct_vote_sets": len(amendment_sets)
            }

        return False, "none", {}


# ──────────────────────────────────────────────────────────────────────────────
# § 6  CONSENSUS ENGINE  — weighted matrix
# ──────────────────────────────────────────────────────────────────────────────

class NodeVerdict:
    """Per-node scoring result."""

    __slots__ = (
        "node_id", "node_class", "trust_weight", "effective_weight",
        "sync_score", "weighted_sync", "uptime_pct", "ledger_seq",
        "ledger_hash", "sync_state", "peer_count", "latency_ms",
        "error_flags", "anomalies", "excluded",
    )

    def __init__(self, sig: dict, trust_w: float, effective_w: float) -> None:
        self.node_id        = sig["node_id"]
        self.node_class     = sig["node_class"]
        self.trust_weight   = trust_w
        self.effective_weight = effective_w
        self.sync_score     = SYNC_STATE_SCORE.get(sig["sync_state"], 0.0)
        self.weighted_sync  = round(self.sync_score * effective_w, 5)
        self.uptime_pct     = sig["uptime_pct"]
        self.ledger_seq     = sig["ledger_seq"]
        self.ledger_hash    = sig["ledger_hash"]
        self.sync_state     = sig["sync_state"]
        self.peer_count     = sig["peer_count"]
        self.latency_ms     = sig["latency_ms"]
        self.error_flags    = sig.get("error_flags", [])
        self.anomalies: list[str] = []
        self.excluded       = False

    def to_dict(self) -> dict:
        return {
            "node_id":          self.node_id,
            "node_class":       self.node_class,
            "sync_state":       self.sync_state,
            "ledger_seq":       self.ledger_seq,
            "ledger_hash":      self.ledger_hash,
            "uptime_pct":       self.uptime_pct,
            "peer_count":       self.peer_count,
            "latency_ms":       self.latency_ms,
            "trust_weight":     self.trust_weight,
            "effective_weight": round(self.effective_weight, 4),
            "sync_score":       self.sync_score,
            "weighted_sync":    self.weighted_sync,
            "error_flags":      self.error_flags,
            "anomalies":        self.anomalies,
            "excluded":         self.excluded,
        }


class ConsensusEngine:
    """
    Weighted consensus matrix across sync state, ledger sequence, uptime.

    Step 1 — compute per-node effective weight (trust × uptime modifier)
    Step 2 — derive weighted sync score → consensus_sync_state
    Step 3 — compute trust-weighted median ledger sequence
    Step 4 — flag anomalous nodes (outliers, diverged, low peers)
    Step 5 — identify canonical ledger hash (highest-weight synced group)
    """

    def run(
        self, signals: list[dict]
    ) -> tuple[list[NodeVerdict], dict[str, Any]]:
        verdicts = self._build_verdicts(signals)
        result   = self._compute_consensus(verdicts)
        return verdicts, result

    # ── step 1: effective weight ─────────────────────────────────────────────

    def _effective_weight(self, sig: dict) -> float:
        base = NODE_TRUST_WEIGHTS.get(sig.get("node_class", "unknown"), 0.40)

        # uptime penalty
        uptime = float(sig.get("uptime_pct", 0))
        if uptime < UPTIME_PENALTY_THRESHOLD:
            # linear penalty: at 0% uptime → weight × 0; at 95% → weight × 1
            uptime_factor = uptime / UPTIME_PENALTY_THRESHOLD
            base = base * uptime_factor

        # latency penalty (logarithmic — high latency reduces reliability)
        latency = float(sig.get("latency_ms", 0))
        if latency > 200:
            latency_factor = max(0.3, 1.0 - math.log(latency / 200) * 0.2)
            base = base * latency_factor

        # offline nodes get near-zero weight (they still vote, negatively)
        if sig.get("sync_state") == "offline":
            base = base * 0.05

        return max(base, 0.01)

    # ── step 2-5: consensus computation ─────────────────────────────────────

    def _build_verdicts(self, signals: list[dict]) -> list[NodeVerdict]:
        verdicts = []
        for sig in signals:
            tw = NODE_TRUST_WEIGHTS.get(sig.get("node_class", "unknown"), 0.40)
            ew = self._effective_weight(sig)
            verdicts.append(NodeVerdict(sig, tw, ew))
        return verdicts

    def _compute_consensus(
        self, verdicts: list[NodeVerdict]
    ) -> dict[str, Any]:

        total_weight = sum(v.effective_weight for v in verdicts)

        # ── weighted sync score ──────────────────────────────────────────────
        weighted_sync_sum = sum(v.weighted_sync for v in verdicts)
        consensus_sync_raw = weighted_sync_sum / total_weight if total_weight else 0.0

        # Map raw score back to state label
        consensus_sync_state = self._score_to_sync_state(consensus_sync_raw)

        # ── trust-weighted median ledger sequence ────────────────────────────
        active_verdicts = [v for v in verdicts if v.ledger_seq > 0]
        if active_verdicts:
            # weighted median: sort by seq, accumulate weight until > 50%
            sorted_v = sorted(active_verdicts, key=lambda v: v.ledger_seq)
            cum_w    = 0.0
            canon_seq = sorted_v[0].ledger_seq
            for v in sorted_v:
                cum_w += v.effective_weight
                if cum_w >= total_weight * 0.5:
                    canon_seq = v.ledger_seq
                    break
        else:
            canon_seq = 0

        # ── flag anomalies ───────────────────────────────────────────────────
        for v in verdicts:
            if v.ledger_seq > 0 and abs(v.ledger_seq - canon_seq) > LEDGER_SEQ_DIVERGENCE_THRESHOLD:
                v.anomalies.append(
                    f"seq_outlier:delta={abs(v.ledger_seq - canon_seq)}"
                )
            if v.peer_count < MIN_PEER_COUNT and v.sync_state != "offline":
                v.anomalies.append(f"low_peer_count:{v.peer_count}")
            if v.latency_ms > 500:
                v.anomalies.append(f"high_latency:{v.latency_ms}ms")
            if v.sync_state in ("diverged", "offline"):
                v.anomalies.append(f"non_participatory:{v.sync_state}")

        # ── canonical ledger hash: highest-weight synced group ───────────────
        hash_weights: dict[str, float] = {}
        for v in verdicts:
            if v.sync_state == "synced" and v.ledger_hash != "000000":
                hash_weights[v.ledger_hash] = (
                    hash_weights.get(v.ledger_hash, 0.0) + v.effective_weight
                )

        canon_hash = None
        if hash_weights:
            canon_hash = max(hash_weights, key=lambda h: hash_weights[h])
            canon_hash_weight = hash_weights[canon_hash]
            canon_hash_pct = round(
                canon_hash_weight / sum(hash_weights.values()) * 100, 1
            )
        else:
            canon_hash_weight = 0.0
            canon_hash_pct = 0.0

        # ── consensus clarity: delta between top two sync groups ─────────────
        sync_groups: dict[str, float] = {}
        for v in verdicts:
            sync_groups[v.sync_state] = (
                sync_groups.get(v.sync_state, 0.0) + v.effective_weight
            )
        sorted_groups = sorted(sync_groups.values(), reverse=True)
        score_delta = (sorted_groups[0] - sorted_groups[1]) / total_weight \
                      if len(sorted_groups) > 1 else 1.0

        consensus_clear = score_delta >= CONSENSUS_CLEAR_DELTA

        return {
            "total_weight":        round(total_weight, 4),
            "weighted_sync_sum":   round(weighted_sync_sum, 4),
            "consensus_sync_raw":  round(consensus_sync_raw, 4),
            "consensus_sync_state":consensus_sync_state,
            "canon_ledger_seq":    canon_seq,
            "canon_ledger_hash":   canon_hash,
            "canon_hash_pct":      canon_hash_pct,
            "sync_groups":         {k: round(v, 4) for k, v in sync_groups.items()},
            "score_delta":         round(score_delta, 4),
            "consensus_clear":     consensus_clear,
        }

    @staticmethod
    def _score_to_sync_state(score: float) -> str:
        if score >= 0.80:   return "synced"
        if score >= 0.40:   return "syncing"
        if score >= 0.05:   return "degraded"
        return "critical"


# ──────────────────────────────────────────────────────────────────────────────
# § 7  HEALTH SCORER
# ──────────────────────────────────────────────────────────────────────────────

class HealthScorer:
    """
    Derives a 0–100 network health score from consensus result + verdict set.

    Score components (all normalised to 100):
      sync_component      40 pts  — weighted sync raw score
      uptime_component    25 pts  — trust-weighted average uptime
      peer_component      15 pts  — nodes above MIN_PEER_COUNT threshold
      latency_component   10 pts  — nodes below 200ms latency
      error_component     10 pts  — inverse of nodes with active error_flags
    """

    def score(
        self,
        verdicts: list[NodeVerdict],
        consensus: dict[str, Any],
    ) -> tuple[float, str, dict[str, float]]:

        n = len(verdicts)
        if n == 0:
            return 0.0, "failed", {}

        total_w = consensus["total_weight"]

        # sync component
        sync_raw = consensus["consensus_sync_raw"]
        # offline nodes pull sync_raw negative; clamp to [0, 1] for scoring
        sync_component = max(0.0, min(1.0, sync_raw)) * 40.0

        # uptime component — trust-weighted mean uptime
        uptime_sum = sum(v.uptime_pct * v.trust_weight for v in verdicts)
        uptime_tw  = sum(v.trust_weight for v in verdicts)
        tw_uptime  = uptime_sum / uptime_tw if uptime_tw else 0.0
        uptime_component = (tw_uptime / 100.0) * 25.0

        # peer connectivity component
        well_connected = sum(
            1 for v in verdicts
            if v.peer_count >= MIN_PEER_COUNT and v.sync_state != "offline"
        )
        peer_component = (well_connected / n) * 15.0

        # latency component
        low_latency = sum(1 for v in verdicts if 0 < v.latency_ms <= 200)
        online_count = sum(1 for v in verdicts if v.sync_state != "offline")
        latency_component = (low_latency / max(online_count, 1)) * 10.0

        # error component — penalise nodes with active error flags
        error_free = sum(1 for v in verdicts if not v.error_flags)
        error_component = (error_free / n) * 10.0

        total = sync_component + uptime_component + peer_component + \
                latency_component + error_component
        total = round(min(100.0, max(0.0, total)), 2)

        # derive status label
        status = "failed"
        for threshold, label in HEALTH_STATUS_BANDS:
            if total >= threshold:
                status = label
                break

        breakdown = {
            "sync":        round(sync_component, 2),
            "uptime":      round(uptime_component, 2),
            "peer":        round(peer_component, 2),
            "latency":     round(latency_component, 2),
            "error_free":  round(error_component, 2),
        }
        return total, status, breakdown


# ──────────────────────────────────────────────────────────────────────────────
# § 8  ORACLE FORMATTER — pf-network-health-v1
# ──────────────────────────────────────────────────────────────────────────────

class OracleFormatter:
    """
    Builds the pf-network-health-v1 output payload and human-readable log.
    """

    def build_payload(
        self,
        accepted:  list[dict],
        rejected:  list[dict],
        verdicts:  list[NodeVerdict],
        consensus: dict[str, Any],
        conflict:  tuple[bool, str, dict],
        score:     float,
        status:    str,
        breakdown: dict[str, float],
    ) -> dict[str, Any]:

        conflict_detected, conflict_type, conflict_detail = conflict

        # routing hint for Hive Mind
        if status in ("failed", "critical"):
            routing_hint = "escalate_immediate"
        elif conflict_detected and conflict_type == "ledger_fork":
            routing_hint = "escalate_fork"
        elif conflict_detected and conflict_type == "sync_split":
            routing_hint = "escalate_sync_split"
        elif status == "degraded":
            routing_hint = "monitor_elevated"
        elif not consensus["consensus_clear"]:
            routing_hint = "await_clarity"
        else:
            routing_hint = "nominal_operations"

        # INTEGRATION STUB — replace with live UNL registry pull
        payload: dict[str, Any] = {
            "schema":          NETWORK_HEALTH_SCHEMA,
            "report_id":       str(uuid.uuid4()),
            "produced_at":     _ts(),
            "oracle_version":  ORACLE_VERSION,

            # ── consensus result ──────────────────────────────────────────────
            "consensus": {
                "sync_state":         consensus["consensus_sync_state"],
                "ledger_seq":         consensus["canon_ledger_seq"],
                "ledger_hash":        consensus["canon_ledger_hash"],
                "ledger_hash_pct":    consensus["canon_hash_pct"],
                "sync_raw_score":     consensus["consensus_sync_raw"],
                "consensus_clear":    consensus["consensus_clear"],
                "score_delta":        consensus["score_delta"],
                "sync_group_weights": consensus["sync_groups"],
            },

            # ── health score ──────────────────────────────────────────────────
            "health": {
                "score":      score,
                "status":     status,
                "breakdown":  breakdown,
            },

            # ── conflict ──────────────────────────────────────────────────────
            "conflict": {
                "detected":    conflict_detected,
                "type":        conflict_type,
                "detail":      conflict_detail,
            },

            # ── routing ───────────────────────────────────────────────────────
            "routing_hint": routing_hint,

            # ── node verdicts ─────────────────────────────────────────────────
            "node_count": {
                "total":    len(accepted) + len(rejected),
                "accepted": len(accepted),
                "rejected": len(rejected),
            },
            "node_verdicts": [v.to_dict() for v in verdicts],

            # ── diagnostics ───────────────────────────────────────────────────
            "diagnostics": {
                "rejected_signals":      rejected,
                "total_weight":          consensus["total_weight"],
                "consensus_clear_delta": CONSENSUS_CLEAR_DELTA,
                "ledger_seq_threshold":  LEDGER_SEQ_DIVERGENCE_THRESHOLD,
                "max_signal_age_s":      MAX_SIGNAL_AGE_S,
                "uptime_penalty_pct":    UPTIME_PENALTY_THRESHOLD,
                "stub":                  True,   # INTEGRATION STUB
            },
        }
        return payload

    def build_log(
        self,
        payload:   dict[str, Any],
        verdicts:  list[NodeVerdict],
        scenario:  str,
    ) -> str:
        c  = payload["consensus"]
        h  = payload["health"]
        cf = payload["conflict"]

        status_emoji = {
            "optimal":  "🟢", "healthy":  "🟢",
            "degraded": "🟡", "critical": "🔴", "failed": "🔴",
        }.get(h["status"], "⚪")

        conflict_emoji = "⚠️ " if cf["detected"] else "✓ "

        lines = [
            "╔══════════════════════════════════════════════════════════════════╗",
            "║     POST FIAT NETWORK HEALTH ORACLE  —  CONFLICT RESOLUTION     ║",
            "╚══════════════════════════════════════════════════════════════════╝",
            f"  Report ID  : {payload['report_id']}",
            f"  Produced   : {payload['produced_at']}",
            f"  Scenario   : {scenario.upper()}",
            f"  Nodes      : {payload['node_count']['accepted']} accepted / "
            f"{payload['node_count']['rejected']} rejected",
            "",
            "── CONSENSUS RESULT ─────────────────────────────────────────────────",
            f"  Sync state  : {c['sync_state'].upper()}  "
            f"(raw score {c['sync_raw_score']:.4f})",
            f"  Ledger seq  : {c['ledger_seq']:,}",
            f"  Ledger hash : {c['ledger_hash'] or 'n/a'}  "
            f"({c['ledger_hash_pct']}% weight agreement)",
            f"  Clear win   : {'YES' if c['consensus_clear'] else 'NO — contested'}  "
            f"(delta {c['score_delta']:.4f}, threshold {CONSENSUS_CLEAR_DELTA})",
            "",
            f"  Sync group weights:",
        ]
        for state, w in sorted(c["sync_group_weights"].items(),
                                key=lambda x: x[1], reverse=True):
            bar = "█" * int(w * 10)
            lines.append(f"    {state:<10}  {bar:<20}  {w:.4f}")

        lines += [
            "",
            "── HEALTH SCORE ─────────────────────────────────────────────────────",
            f"  Score  : {h['score']:>6.2f} / 100   {status_emoji} {h['status'].upper()}",
            f"  Routing: {payload['routing_hint']}",
            "",
            f"  Score breakdown:",
            f"    sync       : {h['breakdown']['sync']:>5.2f} / 40.00",
            f"    uptime     : {h['breakdown']['uptime']:>5.2f} / 25.00",
            f"    peer conn  : {h['breakdown']['peer']:>5.2f} / 15.00",
            f"    latency    : {h['breakdown']['latency']:>5.2f} / 10.00",
            f"    error-free : {h['breakdown']['error_free']:>5.2f} / 10.00",
            "",
            "── CONFLICT ANALYSIS ────────────────────────────────────────────────",
            f"  {conflict_emoji}Conflict detected : {cf['detected']}",
            f"  Type              : {cf['type']}",
        ]
        if cf["detail"]:
            for k, v in cf["detail"].items():
                lines.append(f"    {k}: {v}")

        lines += [
            "",
            "── NODE VERDICTS ────────────────────────────────────────────────────",
            f"  {'NODE ID':<20} {'CLASS':<18} {'SYNC':<10} "
            f"{'SEQ':>10}  {'UPT%':>6}  {'PEERS':>5}  {'EFF-W':>6}  FLAGS",
        ]
        for v in sorted(verdicts,
                        key=lambda x: x.effective_weight, reverse=True):
            flags = []
            if v.anomalies:
                flags += [a.split(":")[0] for a in v.anomalies]
            if v.error_flags:
                flags += v.error_flags
            flag_str = ", ".join(flags[:3]) if flags else "—"
            seq_str  = f"{v.ledger_seq:,}" if v.ledger_seq > 0 else "offline"
            lines.append(
                f"  {v.node_id:<20} {v.node_class:<18} "
                f"{v.sync_state:<10} {seq_str:>10}  "
                f"{v.uptime_pct:>6.1f}  {v.peer_count:>5}  "
                f"{v.effective_weight:>6.3f}  {flag_str}"
            )

        lines += [
            "",
            "── ROUTING INSTRUCTION FOR HIVE MIND ───────────────────────────────",
            f"  Directive : {payload['routing_hint'].upper()}",
            "  Context   : This pf-network-health-v1 payload is the authoritative",
            "              oracle verdict for the current epoch. Hive Mind should",
            "              use 'consensus.ledger_seq' as the reference point for",
            "              all task scheduling decisions. Nodes in 'excluded' or",
            "              'diverged' state must not receive new task assignments.",
            "  INTEGRATION STUB: live UNL telemetry feed not yet active.",
            "═" * 68,
        ]
        return "\n".join(lines)


# ──────────────────────────────────────────────────────────────────────────────
# § 9  PIPELINE ORCHESTRATOR
# ──────────────────────────────────────────────────────────────────────────────

def run_oracle(
    signals: list[dict[str, Any]],
    scenario: str = "unknown",
    verbose: bool = True,
) -> dict[str, Any]:
    """
    Full oracle pipeline:
      validate → detect conflict → consensus → score → format
    Returns pf-network-health-v1 payload dict.
    """
    # validate
    validator = PeerSignalValidator()
    accepted, rejected = validator.validate(signals)

    if not accepted:
        return {
            "schema":       NETWORK_HEALTH_SCHEMA,
            "report_id":    str(uuid.uuid4()),
            "produced_at":  _ts(),
            "error":        "all_signals_rejected",
            "rejected":     rejected,
        }

    # detect conflict
    detector = ConflictDetector()
    conflict  = detector.detect(accepted)

    # consensus
    engine   = ConsensusEngine()
    verdicts, consensus = engine.run(accepted)

    # health score
    scorer   = HealthScorer()
    score, status, breakdown = scorer.score(verdicts, consensus)

    # format
    fmt = OracleFormatter()
    payload = fmt.build_payload(
        accepted, rejected, verdicts, consensus,
        conflict, score, status, breakdown,
    )

    if verbose:
        log = fmt.build_log(payload, verdicts, scenario)
        print(log)

    return payload


# ──────────────────────────────────────────────────────────────────────────────
# § 10  RUN MODES
# ──────────────────────────────────────────────────────────────────────────────

def _run_simulate(scenario: str) -> None:
    signals = generate_mock_peer_signals(scenario)
    payload = run_oracle(signals, scenario=scenario, verbose=True)
    print("\n── RAW pf-network-health-v1 JSON ────────────────────────────────────")
    print(json.dumps(payload, indent=2))


def _run_daemon(scenario: str, interval: int = 15) -> None:
    """INTEGRATION STUB — replace generate_mock_peer_signals with live pull."""
    print(f"[oracle] daemon mode — polling every {interval}s  (Ctrl-C to stop)")
    iteration = 0
    while True:
        iteration += 1
        print(f"\n[oracle] iteration {iteration}  {_ts()}")
        signals = generate_mock_peer_signals(scenario)
        run_oracle(signals, scenario=scenario, verbose=True)
        time.sleep(interval)


def _run_watch(path: str) -> None:
    """
    Tail a .jsonl file; collect signals until '---' flush marker then oracle.
    INTEGRATION STUB — replace with live telemetry WebSocket.
    """
    print(f"[oracle] watch mode — tailing {path}  (Ctrl-C to stop)")
    buffer: list[dict] = []
    with open(path, "r") as fh:
        fh.seek(0, 2)
        while True:
            line = fh.readline()
            if not line:
                time.sleep(0.5)
                continue
            line = line.strip()
            if not line:
                continue
            if line == "---":
                if buffer:
                    run_oracle(buffer, scenario="watch", verbose=True)
                    buffer.clear()
                continue
            try:
                buffer.append(json.loads(line))
            except json.JSONDecodeError as exc:
                print(f"[oracle] bad JSON: {exc}", file=sys.stderr)


# ──────────────────────────────────────────────────────────────────────────────
# § 11  CLI
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pf_network_health_oracle",
        description="Post Fiat Network Health Oracle"
    )
    parser.add_argument(
        "--scenario",
        choices=["conflict", "healthy", "partition"],
        default="conflict",
        help="Mock data scenario (default: conflict)",
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--simulate", action="store_true",
                       help="Run once against mock data (default)")
    group.add_argument("--daemon",   action="store_true",
                       help="Poll mock peer data in a loop (INTEGRATION STUB)")
    group.add_argument("--watch",    metavar="FILE",
                       help="Tail a .jsonl peer-signal file")
    parser.add_argument("--interval", type=int, default=15,
                        help="Daemon poll interval in seconds")
    parser.add_argument("--json-only", action="store_true",
                        help="Emit raw JSON payload only")

    args = parser.parse_args()

    if args.daemon:
        _run_daemon(args.scenario, args.interval)
    elif args.watch:
        _run_watch(args.watch)
    elif args.json_only:
        signals = generate_mock_peer_signals(args.scenario)
        payload = run_oracle(signals, scenario=args.scenario, verbose=False)
        print(json.dumps(payload, indent=2))
    else:
        _run_simulate(args.scenario)


if __name__ == "__main__":
    main()
