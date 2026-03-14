#!/usr/bin/env python3
"""
pf_context_injector.py
──────────────────────
Post Fiat Protocol — Global State Context Injector v1.0

Ingests a pf-global-state-v1 JSON snapshot, extracts high-priority routing
signals, and formats them into a structured pf-context-payload-v1 for
consumption by an LLM or multi-agent router (Hive Mind / Signal Arbiter).

Data flow
  pf-global-state-v1 (JSON)
    → StateParser         — validates + deserialises
    → SignalExtractor     — scores + ranks routing signals
    → ContextFormatter    — builds structured prompt/payload
    → pf-context-payload-v1 (JSON + human-readable log)

Run modes
  --simulate            Parse mock JSON, print context payload, exit
  --daemon              Re-ingest state file on fixed interval (stub)
  --watch FILE          Re-process whenever FILE is updated on disk

INTEGRATION STUB markers indicate live State API connection points.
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
# § 1  THRESHOLDS & SIGNAL SCORING CONFIG
# ──────────────────────────────────────────────────────────────────────────────

# Track status → urgency weight
TRACK_STATUS_WEIGHT: dict[str, float] = {
    "healthy":  0.0,
    "warning":  0.5,
    "degraded": 1.0,
    "offline":  1.5,
    "unknown":  0.8,
}

# Task priority → base urgency score
TASK_PRIORITY_SCORE: dict[str, float] = {
    "critical": 10.0,
    "high":      6.0,
    "medium":    3.0,
    "low":       1.0,
}

# Task status multiplier
TASK_STATUS_MULT: dict[str, float] = {
    "stalled":     2.0,
    "pending":     1.2,
    "in_progress": 0.8,
    "review":      0.6,
}

# Yield alert severity
YIELD_ALERT_SCORE: dict[str, float] = {
    "near_cap":       7.0,
    "risk_threshold": 8.5,
    "apy_drop":       5.0,
    "oracle_stale":   6.5,
}

# UNL consensus below this % → critical network signal
UNL_CONSENSUS_CRITICAL_PCT: float = 80.0

# Signal queue depth above this → warning signal
SIGNAL_QUEUE_DEPTH_WARN: int = 10

# Stalled task age above this (minutes) → escalation eligible
STALLED_ESCALATE_MINUTES: int = 60

# Maximum routing signals to include in context payload
MAX_ROUTING_SIGNALS: int = 12

# Minimum signal urgency score to include in payload
MIN_SIGNAL_URGENCY: float = 1.5


# ──────────────────────────────────────────────────────────────────────────────
# § 2  STATE PARSER
# ──────────────────────────────────────────────────────────────────────────────

class StateParser:
    """
    Validates and deserialises a pf-global-state-v1 JSON document.
    Raises ValueError on schema mismatch; returns typed section accessors.
    """

    REQUIRED_SECTIONS = [
        "network", "active_users", "outstanding_tasks",
        "track_status", "yield_positions", "routing_metadata",
    ]

    def __init__(self, raw: dict[str, Any]) -> None:
        if raw.get("schema") != "pf-global-state-v1":
            raise ValueError(
                f"Unexpected schema '{raw.get('schema')}' — expected pf-global-state-v1"
            )
        missing = [s for s in self.REQUIRED_SECTIONS if s not in raw]
        if missing:
            raise ValueError(f"Missing required sections: {missing}")
        self._raw = raw

    # ── accessors ─────────────────────────────────────────────────────────────
    @property
    def snapshot_id(self) -> str:
        return self._raw.get("snapshot_id", "unknown")

    @property
    def captured_at(self) -> str:
        return self._raw.get("captured_at", "unknown")

    @property
    def network(self) -> dict:
        return self._raw["network"]

    @property
    def active_users(self) -> dict:
        return self._raw["active_users"]

    @property
    def outstanding_tasks(self) -> dict:
        return self._raw["outstanding_tasks"]

    @property
    def track_status(self) -> dict:
        return self._raw["track_status"]

    @property
    def yield_positions(self) -> dict:
        return self._raw["yield_positions"]

    @property
    def routing_metadata(self) -> dict:
        return self._raw["routing_metadata"]

    @property
    def override_flags(self) -> dict:
        return self._raw["routing_metadata"].get("override_flags", {})


# ──────────────────────────────────────────────────────────────────────────────
# § 3  SIGNAL EXTRACTOR
# ──────────────────────────────────────────────────────────────────────────────

class RoutingSignal:
    """Single extracted routing signal with urgency score and metadata."""

    __slots__ = (
        "signal_id", "category", "subcategory", "urgency_score",
        "description", "affected_entities", "recommended_action",
        "escalate", "tags",
    )

    def __init__(
        self,
        category: str,
        subcategory: str,
        urgency_score: float,
        description: str,
        affected_entities: list[str],
        recommended_action: str,
        escalate: bool = False,
        tags: list[str] | None = None,
    ) -> None:
        self.signal_id        = str(uuid.uuid4())[:8]
        self.category         = category
        self.subcategory      = subcategory
        self.urgency_score    = round(urgency_score, 3)
        self.description      = description
        self.affected_entities = affected_entities
        self.recommended_action = recommended_action
        self.escalate         = escalate
        self.tags             = tags or []

    def to_dict(self) -> dict[str, Any]:
        return {
            "signal_id":          self.signal_id,
            "category":           self.category,
            "subcategory":        self.subcategory,
            "urgency_score":      self.urgency_score,
            "description":        self.description,
            "affected_entities":  self.affected_entities,
            "recommended_action": self.recommended_action,
            "escalate":           self.escalate,
            "tags":               self.tags,
        }


class SignalExtractor:
    """
    Walks each section of the parsed state and emits RoutingSignals.
    All extraction methods are independent — add new ones freely.
    """

    def __init__(self, state: StateParser) -> None:
        self._s = state
        self._signals: list[RoutingSignal] = []

    # ── public entry point ────────────────────────────────────────────────────
    def extract(self) -> list[RoutingSignal]:
        self._signals = []
        self._extract_network_signals()
        self._extract_track_signals()
        self._extract_task_signals()
        self._extract_yield_signals()
        self._extract_routing_signals()

        # sort by urgency descending, cap at MAX
        self._signals.sort(key=lambda s: s.urgency_score, reverse=True)
        return [
            s for s in self._signals[:MAX_ROUTING_SIGNALS]
            if s.urgency_score >= MIN_SIGNAL_URGENCY
        ]

    # ── extractors ────────────────────────────────────────────────────────────

    def _extract_network_signals(self) -> None:
        net = self._s.network

        # UNL consensus health
        consensus_pct = float(net.get("consensus_pct", 100))
        unl_healthy   = int(net.get("unl_healthy", 0))
        unl_size      = int(net.get("unl_size", 1))
        degraded      = unl_size - unl_healthy

        if consensus_pct < UNL_CONSENSUS_CRITICAL_PCT:
            urgency = 12.0 + (UNL_CONSENSUS_CRITICAL_PCT - consensus_pct) * 0.3
            self._signals.append(RoutingSignal(
                category   = "network",
                subcategory= "unl_consensus",
                urgency_score = urgency,
                description = (
                    f"UNL consensus at {consensus_pct}% — below critical threshold "
                    f"({UNL_CONSENSUS_CRITICAL_PCT}%). {degraded}/{unl_size} validators degraded."
                ),
                affected_entities = ["network", "all_agents"],
                recommended_action = "halt_non_critical_tasks; escalate_to_hive_mind",
                escalate = True,
                tags = ["network", "unl", "consensus", "critical"],
            ))
        elif degraded > 0:
            urgency = degraded * 1.2
            self._signals.append(RoutingSignal(
                category   = "network",
                subcategory= "unl_degraded_nodes",
                urgency_score = urgency,
                description = (
                    f"{degraded} UNL validator(s) degraded. Consensus holding at {consensus_pct}%."
                ),
                affected_entities = ["validator_health_track"],
                recommended_action = "monitor_closely; flag_for_validator_health_track",
                escalate = False,
                tags = ["network", "unl", "validators"],
            ))

        # amendment votes — signal pending governance actions
        pending_amend = int(net.get("amendment_votes_pending", 0))
        if pending_amend > 0:
            self._signals.append(RoutingSignal(
                category   = "network",
                subcategory= "amendment_pending",
                urgency_score = pending_amend * 2.5,
                description = (
                    f"{pending_amend} amendment vote(s) pending ratification. "
                    "Routing decisions may be invalidated post-amendment."
                ),
                affected_entities = ["hive_mind", "task_node"],
                recommended_action = "defer_long_horizon_tasks; await_amendment_outcome",
                escalate = False,
                tags = ["network", "governance", "amendment"],
            ))

        # ledger close latency
        close_ms = int(net.get("ledger_close_ms", 4000))
        if close_ms > 5000:
            self._signals.append(RoutingSignal(
                category   = "network",
                subcategory= "ledger_latency",
                urgency_score = (close_ms - 5000) / 500,
                description = f"Ledger close time elevated: {close_ms}ms (normal ≤ 4000ms).",
                affected_entities = ["task_node", "signal_arbiter"],
                recommended_action = "reduce_task_submission_rate",
                escalate = False,
                tags = ["network", "latency", "ledger"],
            ))

    def _extract_track_signals(self) -> None:
        tracks = self._s.track_status

        for track_name, track in tracks.items():
            status = track.get("status", "unknown")
            weight = TRACK_STATUS_WEIGHT.get(status, 0.8)
            if weight == 0.0:
                continue

            active = int(track.get("active_nodes", 0))
            total  = int(track.get("total_nodes", 1))
            queue  = int(track.get("signal_queue_depth", 0))
            age_s  = int(track.get("last_signal_age_s", 0))
            err_pct= float(track.get("error_rate_pct", 0))
            last_e = track.get("last_error")

            # base urgency from status weight × node outage ratio
            outage_ratio  = (total - active) / total if total else 0
            base_urgency  = weight * 5.0 + outage_ratio * 4.0

            # amplify for stale signals
            if age_s > 120:
                base_urgency += math.log(age_s / 60) * 1.5

            # amplify for deep queue
            if queue > SIGNAL_QUEUE_DEPTH_WARN:
                base_urgency += (queue - SIGNAL_QUEUE_DEPTH_WARN) * 0.4

            self._signals.append(RoutingSignal(
                category    = "track_health",
                subcategory = track_name,
                urgency_score = base_urgency,
                description = (
                    f"{track_name} is {status.upper()}. "
                    f"Nodes: {active}/{total} active. "
                    f"Signal age: {age_s}s. Queue depth: {queue}. "
                    f"Error rate: {err_pct}%."
                    + (f" Last error: '{last_e}'." if last_e else "")
                ),
                affected_entities = [track_name],
                recommended_action = (
                    f"{'reassign_tasks_from_' + track_name if status == 'degraded' else 'monitor_' + track_name}"
                ),
                escalate = (status in ("degraded", "offline")),
                tags     = ["track_health", track_name, status],
            ))

    def _extract_task_signals(self) -> None:
        tasks_section = self._s.outstanding_tasks
        task_queue    = tasks_section.get("task_queue", [])

        # aggregate critical/high unassigned tasks
        unassigned_critical = [
            t for t in task_queue
            if t.get("priority") == "critical" and t.get("assigned_agent") is None
        ]
        if unassigned_critical:
            ids = [t["task_id"] for t in unassigned_critical]
            self._signals.append(RoutingSignal(
                category   = "task_queue",
                subcategory= "unassigned_critical",
                urgency_score = 11.0 + len(unassigned_critical) * 1.5,
                description = (
                    f"{len(unassigned_critical)} critical task(s) have no assigned agent: "
                    f"{', '.join(ids)}."
                ),
                affected_entities = ids,
                recommended_action = "immediate_agent_assignment_via_hive_mind",
                escalate = True,
                tags = ["tasks", "critical", "unassigned"],
            ))

        # stalled tasks exceeding escalation threshold
        stalled_old = [
            t for t in task_queue
            if t.get("status") == "stalled"
            and int(t.get("stalled_minutes", 0)) >= STALLED_ESCALATE_MINUTES
        ]
        for t in stalled_old:
            priority = t.get("priority", "medium")
            mins     = int(t.get("stalled_minutes", 0))
            base     = TASK_PRIORITY_SCORE.get(priority, 3.0)
            urgency  = base * TASK_STATUS_MULT["stalled"] + math.log(mins / 10) * 0.8

            self._signals.append(RoutingSignal(
                category   = "task_queue",
                subcategory= "stalled_task",
                urgency_score = urgency,
                description = (
                    f"Task {t['task_id']} ({priority}) has been stalled for {mins} min. "
                    f"Assigned: {t.get('assigned_agent', 'none')}. "
                    f"Description: {t.get('description', '')}."
                ),
                affected_entities = [
                    t["task_id"],
                    t.get("assigned_agent", "unassigned"),
                ],
                recommended_action = (
                    "reassign_or_cancel_task; notify_hive_mind"
                    if mins > 120 else "ping_assigned_agent; set_watchdog"
                ),
                escalate = (mins > 120 or priority == "critical"),
                tags = ["tasks", "stalled", priority] + t.get("context_tags", []),
            ))

        # high task queue pressure
        stalled_count  = int(tasks_section.get("by_status", {}).get("stalled", 0))
        pending_count  = int(tasks_section.get("by_status", {}).get("pending", 0))
        critical_count = int(tasks_section.get("by_priority", {}).get("critical", 0))

        if stalled_count > 200 or critical_count > 5:
            self._signals.append(RoutingSignal(
                category   = "task_queue",
                subcategory= "queue_pressure",
                urgency_score = (stalled_count / 50) + (critical_count * 1.2),
                description = (
                    f"Task queue pressure: {stalled_count} stalled, "
                    f"{pending_count} pending, {critical_count} critical unresolved."
                ),
                affected_entities = ["task_node", "hive_mind"],
                recommended_action = "scale_agent_pool; prioritise_drain_stalled",
                escalate = (critical_count > 10),
                tags = ["tasks", "queue_pressure"],
            ))

    def _extract_yield_signals(self) -> None:
        positions = self._s.yield_positions.get("positions", [])

        for pos in positions:
            alert = pos.get("alert")
            if not alert:
                continue

            alert_score = YIELD_ALERT_SCORE.get(alert, 3.0)
            cap_pct     = float(pos.get("capacity_used_pct", 0))
            protocol    = pos["protocol"]
            tvl         = pos["tvl_usd"]
            apy         = pos["apy_pct"]

            # amplify urgency by how far over threshold
            urgency = alert_score + (cap_pct - 70) * 0.12

            self._signals.append(RoutingSignal(
                category   = "yield_position",
                subcategory= alert,
                urgency_score = urgency,
                description = (
                    f"{protocol.upper()} position alert '{alert}': "
                    f"capacity {cap_pct}% used, TVL ${tvl:,}, APY {apy}%."
                ),
                affected_entities = [protocol, "yield_sentinel"],
                recommended_action = (
                    "reduce_allocation; open_rebalance_task"
                    if alert == "near_cap"
                    else "execute_risk_rotation; notify_signal_arbiter"
                ),
                escalate = (cap_pct >= 90 or alert == "risk_threshold"),
                tags = ["yield", protocol, alert],
            ))

    def _extract_routing_signals(self) -> None:
        rmeta = self._s.routing_metadata

        # suppressed agents — flag any that have active tasks
        suppressed = rmeta.get("suppressed_agent_ids", [])
        if suppressed:
            self._signals.append(RoutingSignal(
                category   = "routing",
                subcategory= "suppressed_agents",
                urgency_score = len(suppressed) * 2.0,
                description = (
                    f"{len(suppressed)} agent(s) are suppressed and excluded from routing: "
                    f"{', '.join(suppressed)}."
                ),
                affected_entities = suppressed,
                recommended_action = "audit_suppressed_agents; redistribute_load",
                escalate = False,
                tags = ["routing", "agents", "suppressed"],
            ))

        # override flags
        flags = rmeta.get("override_flags", {})
        if flags.get("force_escalate"):
            self._signals.append(RoutingSignal(
                category   = "routing",
                subcategory= "override_force_escalate",
                urgency_score = 15.0,
                description = "Global override flag 'force_escalate' is active.",
                affected_entities = ["all_agents"],
                recommended_action = "route_all_decisions_to_escalation_queue",
                escalate = True,
                tags = ["routing", "override", "escalate"],
            ))
        if flags.get("maintenance_mode"):
            self._signals.append(RoutingSignal(
                category   = "routing",
                subcategory= "override_maintenance",
                urgency_score = 13.0,
                description = "Maintenance mode active — non-critical task processing paused.",
                affected_entities = ["task_node", "hive_mind"],
                recommended_action = "queue_non_critical; allow_critical_only",
                escalate = False,
                tags = ["routing", "override", "maintenance"],
            ))


# ──────────────────────────────────────────────────────────────────────────────
# § 4  CONTEXT FORMATTER
# ──────────────────────────────────────────────────────────────────────────────

class ContextFormatter:
    """
    Converts extracted RoutingSignals + StateParser into two outputs:
      1. pf-context-payload-v1 (structured JSON for machine consumers)
      2. Human-readable context block (for LLM prompt injection)
    """

    PAYLOAD_SCHEMA = "pf-context-payload-v1"

    def __init__(self, state: StateParser, signals: list[RoutingSignal]) -> None:
        self._state   = state
        self._signals = signals

    # ── JSON payload ──────────────────────────────────────────────────────────

    def build_payload(self) -> dict[str, Any]:
        s = self._state
        net  = s.network
        meta = s.routing_metadata

        escalation_required = any(sig.escalate for sig in self._signals)
        top_urgency = self._signals[0].urgency_score if self._signals else 0.0

        # Derive overall context severity
        if top_urgency >= 11.0 or escalation_required:
            severity = "critical"
        elif top_urgency >= 6.0:
            severity = "elevated"
        elif top_urgency >= 3.0:
            severity = "moderate"
        else:
            severity = "nominal"

        # INTEGRATION STUB — replace last_arbiter_consensus with live arbiter pull
        last_consensus = meta.get("last_arbiter_consensus", {})

        payload = {
            "schema":        self.PAYLOAD_SCHEMA,
            "payload_id":    str(uuid.uuid4()),
            "produced_at":   _ts(),
            "source_snapshot": {
                "snapshot_id": s.snapshot_id,
                "captured_at": s.captured_at,
            },
            "injector_version": "1.0.0",

            # ── network digest ──────────────────────────────────────────────
            "network_digest": {
                "epoch":          net.get("epoch"),
                "chain_height":   net.get("chain_height"),
                "unl_health":     f"{net.get('unl_healthy')}/{net.get('unl_size')}",
                "consensus_pct":  net.get("consensus_pct"),
                "tps_current":    net.get("tps_current"),
                "ledger_close_ms":net.get("ledger_close_ms"),
            },

            # ── routing context ─────────────────────────────────────────────
            "routing_context": {
                "severity":            severity,
                "escalation_required": escalation_required,
                "active_agents":       meta.get("active_agent_ids", []),
                "suppressed_agents":   meta.get("suppressed_agent_ids", []),
                "override_flags":      s.override_flags,
                "last_consensus":      last_consensus,
            },

            # ── signals ─────────────────────────────────────────────────────
            "signal_count":   len(self._signals),
            "routing_signals": [sig.to_dict() for sig in self._signals],

            # ── task summary ─────────────────────────────────────────────────
            "task_summary": {
                "total":          s.outstanding_tasks.get("total"),
                "by_priority":    s.outstanding_tasks.get("by_priority"),
                "by_status":      s.outstanding_tasks.get("by_status"),
                "oldest_stalled_minutes": s.outstanding_tasks.get("oldest_stalled_minutes"),
            },

            # ── yield summary ────────────────────────────────────────────────
            "yield_summary": {
                "total_tvl_usd":  s.yield_positions.get("total_tvl_usd"),
                "positions": [
                    {
                        "protocol": p["protocol"],
                        "tvl_usd":  p["tvl_usd"],
                        "apy_pct":  p["apy_pct"],
                        "capacity_used_pct": p["capacity_used_pct"],
                        "alert":    p.get("alert"),
                    }
                    for p in s.yield_positions.get("positions", [])
                ],
            },

            # ── diagnostics ──────────────────────────────────────────────────
            "diagnostics": {
                "signals_extracted":     len(self._signals),
                "min_urgency_threshold": MIN_SIGNAL_URGENCY,
                "max_signals_cap":       MAX_ROUTING_SIGNALS,
                "escalation_signals":    [
                    sig.signal_id for sig in self._signals if sig.escalate
                ],
            },
        }
        return payload

    # ── human-readable context block ─────────────────────────────────────────

    def build_prompt_block(self, payload: dict[str, Any]) -> str:
        """
        Formats the payload into an LLM-injectable context block.
        Suitable for insertion into a system prompt or user turn.
        """
        rc  = payload["routing_context"]
        nd  = payload["network_digest"]
        ts  = payload["task_summary"]
        ys  = payload["yield_summary"]
        sigs= payload["routing_signals"]

        sev_emoji = {
            "critical": "🔴", "elevated": "🟠",
            "moderate": "🟡", "nominal":  "🟢"
        }.get(rc["severity"], "⚪")

        lines = [
            "╔══════════════════════════════════════════════════════════════════╗",
            "║     POST FIAT GLOBAL STATE CONTEXT INJECTION                    ║",
            "╚══════════════════════════════════════════════════════════════════╝",
            f"  Snapshot   : {payload['source_snapshot']['snapshot_id']}",
            f"  Captured   : {payload['source_snapshot']['captured_at']}",
            f"  Injected   : {payload['produced_at']}",
            f"  Severity   : {sev_emoji} {rc['severity'].upper()}",
            f"  Escalate   : {'YES ⚠' if rc['escalation_required'] else 'no'}",
            "",
            "── NETWORK ─────────────────────────────────────────────────────────",
            f"  Epoch       : {nd['epoch']}  |  Chain height: {nd['chain_height']:,}",
            f"  UNL health  : {nd['unl_health']}  |  Consensus: {nd['consensus_pct']}%",
            f"  TPS current : {nd['tps_current']}  |  Ledger close: {nd['ledger_close_ms']}ms",
            "",
            "── ACTIVE AGENTS ───────────────────────────────────────────────────",
            f"  Active    : {', '.join(rc['active_agents'])}",
        ]
        if rc["suppressed_agents"]:
            lines.append(f"  Suppressed: {', '.join(rc['suppressed_agents'])}  ⚠")
        lines += [
            "",
            "── TASK QUEUE ──────────────────────────────────────────────────────",
            f"  Total     : {ts['total']}",
            f"  Priority  : " + "  ".join(
                f"{k.upper()}={v}" for k, v in (ts.get("by_priority") or {}).items()
            ),
            f"  Status    : " + "  ".join(
                f"{k.upper()}={v}" for k, v in (ts.get("by_status") or {}).items()
            ),
            f"  Oldest stalled: {ts['oldest_stalled_minutes']} min",
            "",
            "── YIELD POSITIONS ─────────────────────────────────────────────────",
            f"  Total TVL : ${ys['total_tvl_usd']:,}",
        ]
        for pos in ys["positions"]:
            alert_tag = f"  ⚠ {pos['alert']}" if pos.get("alert") else ""
            lines.append(
                f"  {pos['protocol'].upper():<10}"
                f"  ${pos['tvl_usd']:>10,}"
                f"  APY {pos['apy_pct']:>5.1f}%"
                f"  Cap {pos['capacity_used_pct']:>3}%"
                f"{alert_tag}"
            )
        lines += [
            "",
            f"── ROUTING SIGNALS  ({len(sigs)} extracted) ──────────────────────────────",
        ]
        for i, sig in enumerate(sigs, 1):
            esc_tag = "  [ESCALATE]" if sig["escalate"] else ""
            lines.append(
                f"  [{i:02d}] [{sig['urgency_score']:>6.2f}] "
                f"{sig['category'].upper()}/{sig['subcategory']}{esc_tag}"
            )
            lines.append(f"        {sig['description'][:95]}")
            lines.append(f"        → {sig['recommended_action']}")
            if sig["tags"]:
                lines.append(f"        tags: {', '.join(sig['tags'])}")
            lines.append("")

        # last consensus summary
        lc = rc.get("last_consensus", {})
        if lc:
            lines += [
                "── LAST ARBITER CONSENSUS ──────────────────────────────────────────",
                f"  ID       : {lc.get('consensus_id', 'n/a')}",
                f"  Action   : {lc.get('winning_action')} → {lc.get('winning_protocol')}",
                f"  Routing  : {lc.get('routing_hint')}",
                f"  At       : {lc.get('produced_at')}",
                "",
            ]

        lines += [
            "── ROUTING INSTRUCTIONS FOR AGENTS ─────────────────────────────────",
            "  You are operating within the Post Fiat multi-agent coordination",
            "  system. The above state snapshot defines your current operational",
            "  context. Prioritise signals with escalate=true before processing",
            "  any queue items. Do not act on tasks assigned to suppressed agents.",
            "  All yield rotation decisions must pass through the Signal Arbiter.",
            "  INTEGRATION STUB: live state feed not yet active — snapshot only.",
            "═" * 68,
        ]
        return "\n".join(lines)


# ──────────────────────────────────────────────────────────────────────────────
# § 5  PIPELINE ORCHESTRATOR
# ──────────────────────────────────────────────────────────────────────────────

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def run_pipeline(raw_state: dict[str, Any]) -> tuple[dict, str]:
    """
    Full pipeline: parse → extract → format.
    Returns (payload_dict, prompt_block_str).
    """
    state   = StateParser(raw_state)
    signals = SignalExtractor(state).extract()
    fmt     = ContextFormatter(state, signals)
    payload = fmt.build_payload()
    block   = fmt.build_prompt_block(payload)
    return payload, block


def load_state_file(path: str) -> dict[str, Any]:
    with open(path, "r") as fh:
        return json.load(fh)


# ──────────────────────────────────────────────────────────────────────────────
# § 6  RUN MODES
# ──────────────────────────────────────────────────────────────────────────────

def _run_simulate(state_path: str) -> None:
    raw = load_state_file(state_path)
    payload, block = run_pipeline(raw)

    print(block)
    print("\n── RAW pf-context-payload-v1 JSON ──────────────────────────────────")
    print(json.dumps(payload, indent=2))


def _run_daemon(state_path: str, interval: int = 15) -> None:
    """
    INTEGRATION STUB — replace load_state_file with live State API poll.
    """
    print(f"[injector] daemon mode — re-ingesting {state_path} every {interval}s")
    iteration = 0
    while True:
        iteration += 1
        print(f"\n[injector] iteration {iteration}  {_ts()}")
        try:
            raw = load_state_file(state_path)
            payload, block = run_pipeline(raw)
            print(block)
        except Exception as exc:
            print(f"[injector] ERROR: {exc}", file=sys.stderr)
        time.sleep(interval)


def _run_watch(state_path: str) -> None:
    """
    Re-process whenever the state file is modified (mtime polling).
    INTEGRATION STUB — replace with inotify or State API webhook.
    """
    print(f"[injector] watch mode — monitoring {state_path}  (Ctrl-C to stop)")
    last_mtime = None
    while True:
        try:
            mtime = os.path.getmtime(state_path)
            if mtime != last_mtime:
                last_mtime = mtime
                print(f"\n[injector] state file updated  {_ts()}")
                raw = load_state_file(state_path)
                payload, block = run_pipeline(raw)
                print(block)
        except Exception as exc:
            print(f"[injector] ERROR: {exc}", file=sys.stderr)
        time.sleep(1.0)


# ──────────────────────────────────────────────────────────────────────────────
# § 7  CLI
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pf_context_injector",
        description="Post Fiat Global State Context Injector"
    )
    parser.add_argument(
        "state_file",
        nargs="?",
        default="pf_global_state_mock.json",
        help="Path to pf-global-state-v1 JSON file (default: pf_global_state_mock.json)"
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--simulate", action="store_true",
                       help="Parse file once, print context payload, exit (default)")
    group.add_argument("--daemon", action="store_true",
                       help="Re-ingest state file on a fixed interval")
    group.add_argument("--watch", action="store_true",
                       help="Re-process whenever the state file is modified")
    parser.add_argument("--interval", type=int, default=15,
                        help="Daemon poll interval in seconds (default: 15)")
    parser.add_argument("--json-only", action="store_true",
                        help="Output only the raw JSON payload, no human-readable block")

    args = parser.parse_args()

    if not os.path.exists(args.state_file):
        print(f"[injector] ERROR: state file '{args.state_file}' not found.", file=sys.stderr)
        sys.exit(1)

    if args.daemon:
        _run_daemon(args.state_file, args.interval)
    elif args.watch:
        _run_watch(args.state_file)
    else:
        if args.json_only:
            raw = load_state_file(args.state_file)
            payload, _ = run_pipeline(raw)
            print(json.dumps(payload, indent=2))
        else:
            _run_simulate(args.state_file)


if __name__ == "__main__":
    main()
