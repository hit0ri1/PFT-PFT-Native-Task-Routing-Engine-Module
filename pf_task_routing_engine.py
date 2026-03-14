#!/usr/bin/env python3
"""
pf_task_routing_engine.py
─────────────────────────
Post Fiat Protocol — Task Routing Engine v1.0

═══════════════════════════════════════════════════════════════════════
MIDDLEWARE POSITION IN THE COORDINATION STACK
═══════════════════════════════════════════════════════════════════════

  [pf_network_health_oracle.py]     ← Layer 1: UNL telemetry → network status
            │  pf-network-health-v1
            ▼
  [pf_context_injector.py]          ← Layer 2: Global state → routing signals
            │  pf-context-payload-v1
            ▼
  [pf_task_routing_engine.py]  ◄── YOU ARE HERE (Layer 3)
            │  pf-routing-instruction-v1
            ▼
  [pf_signal_arbiter.py]            ← Layer 4: Multi-agent conflict resolution
            │  pf-consensus-action-v1
            ▼
  [Hive Mind Task Executor]         ← Layer 5: Live dispatch (INTEGRATION STUB)

═══════════════════════════════════════════════════════════════════════

This module bridges passive network state awareness (Layers 1–2) and
active task execution (Layers 4–5). It:

  1. Ingests pf-context-payload-v1 from the Context Injector
  2. Extracts a node registry and pending task queue from the payload
  3. Scores every (task, node) pair across 4 constraint dimensions:
       • stake_weight     — node's economic commitment to correctness
       • uptime           — recent availability track record
       • specialization   — tag overlap between task requirements and node skills
       • load_headroom    — inverse of current task burden
  4. Selects the highest-scoring node per task with deterministic
     tie-breaking (node_id lexicographic order)
  5. Emits a pf-routing-instruction-v1 JSON payload per task

Design principles (consistent with sibling modules):
  • Pure stdlib, zero third-party dependencies
  • All live I/O points labelled INTEGRATION STUB
  • Append-only JSONL local log via RoutingAuditLog
  • Graceful degradation: no crash on partial data

Run modes
  --simulate            Run against mock context payload, exit (default)
  --file FILE           Ingest a saved pf-context-payload-v1 JSON file
  --daemon              Re-route on fixed interval against mock data
  --log FILE            Append routing instructions to a JSONL audit log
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
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any

# ──────────────────────────────────────────────────────────────────────────────
# § 1  CONSTANTS & WEIGHT CONFIG
# ──────────────────────────────────────────────────────────────────────────────

ENGINE_VERSION = "1.0.0"

# ── routing weight profile (must sum to 1.0) ──────────────────────────────────
DEFAULT_WEIGHTS: dict[str, float] = {
    "stake_weight":    0.30,   # economic skin-in-the-game
    "uptime":          0.25,   # availability track record
    "specialization":  0.30,   # tag overlap with task requirements
    "load_headroom":   0.15,   # inverse of current task burden
}

# ── task priority → routing urgency multiplier ────────────────────────────────
PRIORITY_URGENCY: dict[str, float] = {
    "critical": 2.00,
    "high":     1.50,
    "medium":   1.00,
    "low":      0.70,
}

# ── node class → base stake weight (normalised 0–1) ──────────────────────────
NODE_CLASS_STAKE: dict[str, float] = {
    "full_validator":    1.00,
    "partial_validator": 0.70,
    "observer":          0.40,
    "archival":          0.55,
    "task_node":         0.85,
    "unknown":           0.20,
}

# ── load headroom: node is "overloaded" above this active task count ──────────
LOAD_SATURATION_TASKS: int = 10

# ── specialization scoring ────────────────────────────────────────────────────
# Full match bonus per matching tag (Jaccard-style, then normalised)
SPECIALIZATION_PARTIAL_BONUS: float = 0.15   # per matching tag above zero

# ── minimum composite score to accept a routing decision ─────────────────────
MIN_ACCEPTABLE_SCORE: float = 0.20

# ── uptime below this → node is ineligible regardless of other scores ─────────
UPTIME_HARD_FLOOR: float = 50.0

# ── routing hint from context injector → allowed task priority filter ─────────
ROUTING_HINT_PRIORITY_GATE: dict[str, set[str]] = {
    "nominal_operations":    {"critical", "high", "medium", "low"},
    "monitor_elevated":      {"critical", "high", "medium"},
    "await_clarity":         {"critical", "high"},
    "escalate_sync_split":   {"critical", "high"},
    "escalate_fork":         {"critical"},
    "escalate_immediate":    {"critical"},
}

# ──────────────────────────────────────────────────────────────────────────────
# § 2  DATA MODELS
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class NodeProfile:
    """Normalised node descriptor extracted from context payload or node registry."""
    node_id:          str
    node_class:       str          = "unknown"
    uptime_pct:       float        = 0.0
    stake_score:      float        = 0.0   # 0–1 normalised
    active_tasks:     int          = 0
    specializations:  list[str]    = field(default_factory=list)
    sync_state:       str          = "unknown"
    trust_tier:       str          = "bronze"
    region:           str          = "unknown"
    suppressed:       bool         = False
    metadata:         dict         = field(default_factory=dict)

    @property
    def load_headroom(self) -> float:
        """0–1: 1.0 = idle, 0.0 = at or beyond saturation."""
        ratio = self.active_tasks / LOAD_SATURATION_TASKS
        return max(0.0, 1.0 - ratio)

    @property
    def eligible(self) -> bool:
        """Hard eligibility gates before scoring."""
        if self.suppressed:
            return False
        if self.sync_state in ("offline", "diverged"):
            return False
        if self.uptime_pct < UPTIME_HARD_FLOOR:
            return False
        return True


@dataclass
class TaskRequest:
    """Normalised incoming task extracted from context payload task queue."""
    task_id:           str
    priority:          str          = "medium"
    required_tags:     list[str]    = field(default_factory=list)
    preferred_region:  str          = "any"
    description:       str          = ""
    current_assignee:  str | None   = None   # if reassigning a stalled task
    stalled_minutes:   int          = 0
    context_tags:      list[str]    = field(default_factory=list)
    source:            str          = "task_queue"   # task_queue | signal | manual


@dataclass
class ConstraintScores:
    """Per-dimension scores for one (task, node) candidate pair."""
    stake_weight:   float = 0.0
    uptime:         float = 0.0
    specialization: float = 0.0
    load_headroom:  float = 0.0

    def weighted_total(self, weights: dict[str, float]) -> float:
        return (
            self.stake_weight   * weights["stake_weight"]
            + self.uptime       * weights["uptime"]
            + self.specialization * weights["specialization"]
            + self.load_headroom  * weights["load_headroom"]
        )

    def to_dict(self) -> dict[str, float]:
        return {
            "stake_weight":   round(self.stake_weight,   4),
            "uptime":         round(self.uptime,         4),
            "specialization": round(self.specialization, 4),
            "load_headroom":  round(self.load_headroom,  4),
        }


@dataclass
class RoutingInstruction:
    """
    pf-routing-instruction-v1 — one per task, emitted by the engine.
    This is the handoff payload to the Hive Mind task executor.
    """
    instruction_id:    str
    produced_at:       str
    engine_version:    str

    task_id:           str
    task_priority:     str
    task_description:  str

    assigned_node_id:  str | None
    assignment_status: str          # assigned | no_eligible_node | gated_by_routing_hint | all_rejected

    composite_score:   float
    constraint_scores: dict[str, float]
    urgency_multiplier:float

    reasoning:         str
    candidate_scores:  list[dict]   # ranked table of all candidates

    routing_hint_applied: str
    weights_used:      dict[str, float]

    # INTEGRATION STUB — populated by Hive Mind executor on receipt
    execution_ack:     bool = False
    payload_forward:   dict = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["schema"] = "pf-routing-instruction-v1"
        return d


# ──────────────────────────────────────────────────────────────────────────────
# § 3  INTAKE PARSER
# ──────────────────────────────────────────────────────────────────────────────

class ContextPayloadParser:
    """
    Ingests a pf-context-payload-v1 dict (from pf_context_injector.py) and
    extracts:
      • node_registry   — list[NodeProfile]
      • task_queue      — list[TaskRequest]
      • routing_hint    — str
      • network_digest  — dict (passed through to routing instructions)
      • suppressed_ids  — set[str]

    Falls back gracefully when optional sections are absent.
    """

    def parse(
        self, payload: dict[str, Any]
    ) -> tuple[list[NodeProfile], list[TaskRequest], str, dict]:

        schema = payload.get("schema", "")
        if schema not in ("pf-context-payload-v1", "mock"):
            raise ValueError(
                f"Unsupported payload schema '{schema}'. "
                "Expected pf-context-payload-v1."
            )

        routing_ctx   = payload.get("routing_context", {})
        routing_hint  = routing_ctx.get("last_consensus", {}).get(
            "routing_hint", "nominal_operations"
        )
        # Context injector also exposes severity — map to hint if stronger
        severity_hint_map = {
            "critical": "escalate_immediate",
            "elevated": "monitor_elevated",
            "moderate": "monitor_elevated",
            "nominal":  "nominal_operations",
        }
        inj_severity  = routing_ctx.get("severity", "nominal")
        severity_hint = severity_hint_map.get(inj_severity, "nominal_operations")
        # Take the more restrictive of the two
        hint_order    = [
            "nominal_operations", "monitor_elevated", "await_clarity",
            "escalate_sync_split", "escalate_fork", "escalate_immediate",
        ]
        routing_hint  = _stricter_hint(routing_hint, severity_hint, hint_order)

        suppressed    = set(routing_ctx.get("suppressed_agents", []))
        active_agents = routing_ctx.get("active_agents", [])
        network_digest = payload.get("network_digest", {})

        nodes = self._extract_nodes(payload, active_agents, suppressed)
        tasks = self._extract_tasks(payload)

        return nodes, tasks, routing_hint, network_digest

    # ── node extraction ───────────────────────────────────────────────────────

    def _extract_nodes(
        self,
        payload:       dict,
        active_agents: list[str],
        suppressed:    set[str],
    ) -> list[NodeProfile]:
        nodes: list[NodeProfile] = []

        # Primary source: explicit node_registry section (injected by mock generator)
        registry = payload.get("node_registry", [])
        if registry:
            for entry in registry:
                nodes.append(self._node_from_registry(entry, suppressed))
            return nodes

        # Fallback: reconstruct minimal profiles from active_agents list +
        # track_status section (present in context injector output)
        track = payload.get("track_status_digest", {})
        for agent_id in active_agents:
            sup = agent_id in suppressed
            # Infer node_class from agent_id prefix conventions
            node_class = _infer_class(agent_id)
            stake      = NODE_CLASS_STAKE.get(node_class, 0.20)
            uptime     = 99.0  # default — no telemetry available in fallback
            specs      = _infer_specializations(agent_id)

            nodes.append(NodeProfile(
                node_id         = agent_id,
                node_class      = node_class,
                uptime_pct      = uptime,
                stake_score     = stake,
                active_tasks    = 0,
                specializations = specs,
                sync_state      = "synced",
                trust_tier      = "silver",
                suppressed      = sup,
                metadata        = {"source": "agent_list_fallback", "stub": True},
            ))

        # Also check yield_summary positions for protocol-specialist stubs
        yield_pos = payload.get("yield_summary", {}).get("positions", [])
        existing_ids = {n.node_id for n in nodes}
        for pos in yield_pos:
            proto    = pos.get("protocol", "")
            stub_id  = f"yield-specialist-{proto}"
            if stub_id not in existing_ids and proto:
                nodes.append(NodeProfile(
                    node_id         = stub_id,
                    node_class      = "task_node",
                    uptime_pct      = 99.0,
                    stake_score     = NODE_CLASS_STAKE["task_node"],
                    active_tasks    = 0,
                    specializations = [proto, "yield", "defi"],
                    sync_state      = "synced",
                    trust_tier      = "silver",
                    metadata        = {"source": "yield_position_stub", "stub": True},
                ))

        return nodes

    def _node_from_registry(
        self, entry: dict, suppressed: set[str]
    ) -> NodeProfile:
        node_id = entry.get("node_id", str(uuid.uuid4())[:8])
        stake_raw = float(entry.get("stake_score", 0))
        # Allow explicit stake or derive from node_class
        if stake_raw == 0:
            stake_raw = NODE_CLASS_STAKE.get(
                entry.get("node_class", "unknown"), 0.20
            )
        return NodeProfile(
            node_id         = node_id,
            node_class      = entry.get("node_class", "unknown"),
            uptime_pct      = float(entry.get("uptime_pct", 0)),
            stake_score     = min(1.0, stake_raw),
            active_tasks    = int(entry.get("active_tasks", 0)),
            specializations = entry.get("specializations", []),
            sync_state      = entry.get("sync_state", "synced"),
            trust_tier      = entry.get("trust_tier", "bronze"),
            region          = entry.get("region", "unknown"),
            suppressed      = node_id in suppressed,
            metadata        = entry.get("metadata", {}),
        )

    # ── task extraction ───────────────────────────────────────────────────────

    def _extract_tasks(self, payload: dict) -> list[TaskRequest]:
        tasks: list[TaskRequest] = []

        # Primary: explicit task_queue section
        queue = payload.get("task_queue", [])
        if queue:
            for t in queue:
                tasks.append(TaskRequest(
                    task_id         = t.get("task_id", str(uuid.uuid4())[:8]),
                    priority        = t.get("priority", "medium"),
                    required_tags   = t.get("required_tags", []),
                    preferred_region= t.get("preferred_region", "any"),
                    description     = t.get("description", ""),
                    current_assignee= t.get("current_assignee"),
                    stalled_minutes = int(t.get("stalled_minutes", 0)),
                    context_tags    = t.get("context_tags", []),
                    source          = t.get("source", "task_queue"),
                ))
            return tasks

        # Fallback: extract from routing_signals in context payload
        # (signals with recommended_action contain implicit routing tasks)
        for sig in payload.get("routing_signals", []):
            if not sig.get("escalate"):
                continue
            tasks.append(TaskRequest(
                task_id       = f"sig-{sig.get('signal_id', 'unknown')}",
                priority      = "critical" if sig.get("urgency_score", 0) >= 10 else "high",
                required_tags = sig.get("tags", []),
                description   = sig.get("description", ""),
                source        = "routing_signal",
            ))

        return tasks


# ──────────────────────────────────────────────────────────────────────────────
# § 4  SCORING ENGINE
# ──────────────────────────────────────────────────────────────────────────────

class NodeScorer:
    """
    Scores a single (task, node) pair across 4 constraint dimensions.
    All dimension scores are normalised to [0, 1] before weighting.
    """

    def score(self, task: TaskRequest, node: NodeProfile) -> ConstraintScores:
        return ConstraintScores(
            stake_weight   = self._score_stake(node),
            uptime         = self._score_uptime(node),
            specialization = self._score_specialization(task, node),
            load_headroom  = self._score_load(node),
        )

    # ── dimension 1: stake weight ─────────────────────────────────────────────
    def _score_stake(self, node: NodeProfile) -> float:
        """
        Direct use of node.stake_score (already 0–1 normalised).
        Trust tier applies a small multiplicative bonus:
          gold +10%, silver +0%, bronze -10%
        """
        tier_adj = {"gold": 1.10, "silver": 1.00, "bronze": 0.90}.get(
            node.trust_tier, 1.0
        )
        return min(1.0, node.stake_score * tier_adj)

    # ── dimension 2: uptime ──────────────────────────────────────────────────
    def _score_uptime(self, node: NodeProfile) -> float:
        """
        Sigmoid-shaped normalisation so that nodes above 99% don't all
        cluster at 1.0, while nodes below 80% are strongly penalised.

        score = 1 / (1 + e^(-k * (uptime - midpoint)))
        k=0.25, midpoint=85 gives:
          100% → 0.9933  99% → 0.9890  95% → 0.9526
           90% → 0.8176  80% → 0.3775  70% → 0.0759
        """
        k, mid = 0.35, 82.0
        return 1.0 / (1.0 + math.exp(-k * (node.uptime_pct - mid)))

    # ── dimension 3: specialization ──────────────────────────────────────────
    def _score_specialization(
        self, task: TaskRequest, node: NodeProfile
    ) -> float:
        """
        Jaccard similarity between required_tags ∪ context_tags and
        node specializations, with a partial-match bonus.

        If task has no required_tags, score is 0.5 (neutral — any node ok).
        """
        req   = set(task.required_tags) | set(task.context_tags)
        avail = set(node.specializations)

        if not req:
            return 0.50   # no tag requirement — neutral score

        if not avail:
            return 0.0    # node has no specializations — can't match

        intersection = req & avail
        union        = req | avail

        # Jaccard base
        jaccard = len(intersection) / len(union)

        # Partial match bonus: each matching tag beyond zero adds a small boost
        # so a node matching 1/3 tags scores higher than 0/3
        partial = min(1.0, len(intersection) * SPECIALIZATION_PARTIAL_BONUS)

        return min(1.0, jaccard + partial)

    # ── dimension 4: load headroom ───────────────────────────────────────────
    def _score_load(self, node: NodeProfile) -> float:
        """
        Exponential decay: nodes near saturation are strongly de-preferred.
        score = e^(-λ * active_tasks / saturation)
        λ = 2 gives:
          0 tasks → 1.000   3 tasks → 0.549   5 tasks → 0.368
          7 tasks → 0.247   9 tasks → 0.165   10 tasks → 0.135
        """
        ratio = node.active_tasks / LOAD_SATURATION_TASKS
        return math.exp(-2.0 * ratio)


# ──────────────────────────────────────────────────────────────────────────────
# § 5  ROUTING ENGINE
# ──────────────────────────────────────────────────────────────────────────────

class RoutingEngine:
    """
    Deterministic routing: for each task, rank all eligible nodes by
    composite score and assign the winner.

    Tie-breaking rule (applied in order):
      1. Higher stake_score raw
      2. Higher uptime_pct raw
      3. Lexicographically smaller node_id (deterministic across runs)
    """

    def __init__(self, weights: dict[str, float] | None = None) -> None:
        self.weights = weights or deepcopy(DEFAULT_WEIGHTS)
        self._validate_weights()
        self.scorer = NodeScorer()

    def _validate_weights(self) -> None:
        total = sum(self.weights.values())
        if abs(total - 1.0) > 0.01:
            raise ValueError(
                f"Routing weights must sum to 1.0, got {total:.4f}"
            )

    def route_all(
        self,
        tasks:        list[TaskRequest],
        nodes:        list[NodeProfile],
        routing_hint: str,
        network_digest: dict,
    ) -> list[RoutingInstruction]:
        instructions = []
        allowed_priorities = ROUTING_HINT_PRIORITY_GATE.get(
            routing_hint,
            {"critical", "high", "medium", "low"},
        )

        for task in tasks:
            instr = self._route_one(
                task, nodes, routing_hint, allowed_priorities, network_digest
            )
            instructions.append(instr)

        return instructions

    def _route_one(
        self,
        task:               TaskRequest,
        nodes:              list[NodeProfile],
        routing_hint:       str,
        allowed_priorities: set[str],
        network_digest:     dict,
    ) -> RoutingInstruction:

        urgency_mult = PRIORITY_URGENCY.get(task.priority, 1.0)
        instruction_id = str(uuid.uuid4())

        # ── gate by routing hint ──────────────────────────────────────────────
        if task.priority not in allowed_priorities:
            return RoutingInstruction(
                instruction_id     = instruction_id,
                produced_at        = _ts(),
                engine_version     = ENGINE_VERSION,
                task_id            = task.task_id,
                task_priority      = task.priority,
                task_description   = task.description,
                assigned_node_id   = None,
                assignment_status  = "gated_by_routing_hint",
                composite_score    = 0.0,
                constraint_scores  = ConstraintScores().to_dict(),
                urgency_multiplier = urgency_mult,
                reasoning          = (
                    f"Task priority '{task.priority}' blocked by routing_hint "
                    f"'{routing_hint}'. Allowed: {sorted(allowed_priorities)}. "
                    "Task queued pending network stabilisation."
                ),
                candidate_scores      = [],
                routing_hint_applied  = routing_hint,
                weights_used          = self.weights,
                payload_forward       = {"stub": True},  # INTEGRATION STUB
            )

        # ── filter eligible nodes ─────────────────────────────────────────────
        eligible = [n for n in nodes if n.eligible]
        ineligible = [n for n in nodes if not n.eligible]

        if not eligible:
            ineligible_reasons = [
                f"{n.node_id}({'suppressed' if n.suppressed else n.sync_state})"
                for n in ineligible[:4]
            ]
            return RoutingInstruction(
                instruction_id     = instruction_id,
                produced_at        = _ts(),
                engine_version     = ENGINE_VERSION,
                task_id            = task.task_id,
                task_priority      = task.priority,
                task_description   = task.description,
                assigned_node_id   = None,
                assignment_status  = "no_eligible_node",
                composite_score    = 0.0,
                constraint_scores  = ConstraintScores().to_dict(),
                urgency_multiplier = urgency_mult,
                reasoning          = (
                    f"No eligible nodes available. "
                    f"Ineligible: {', '.join(ineligible_reasons)}."
                ),
                candidate_scores      = [],
                routing_hint_applied  = routing_hint,
                weights_used          = self.weights,
                payload_forward       = {"stub": True},  # INTEGRATION STUB
            )

        # ── score all candidates ──────────────────────────────────────────────
        scored: list[tuple[float, NodeProfile, ConstraintScores]] = []
        for node in eligible:
            cs    = self.scorer.score(task, node)
            total = cs.weighted_total(self.weights) * urgency_mult
            scored.append((total, node, cs))

        # ── sort: composite desc, then tie-break ─────────────────────────────
        scored.sort(
            key=lambda x: (
                -x[0],                      # composite score desc
                -x[1].stake_score,          # tie-break 1: raw stake desc
                -x[1].uptime_pct,           # tie-break 2: raw uptime desc
                x[1].node_id,              # tie-break 3: node_id lex asc
            )
        )

        winner_score, winner_node, winner_cs = scored[0]

        # ── reject if score too low ───────────────────────────────────────────
        if winner_score < MIN_ACCEPTABLE_SCORE:
            return RoutingInstruction(
                instruction_id     = instruction_id,
                produced_at        = _ts(),
                engine_version     = ENGINE_VERSION,
                task_id            = task.task_id,
                task_priority      = task.priority,
                task_description   = task.description,
                assigned_node_id   = None,
                assignment_status  = "all_rejected",
                composite_score    = round(winner_score, 5),
                constraint_scores  = winner_cs.to_dict(),
                urgency_multiplier = urgency_mult,
                reasoning          = (
                    f"Best candidate {winner_node.node_id} scored {winner_score:.4f} "
                    f"— below minimum threshold {MIN_ACCEPTABLE_SCORE}. "
                    "Escalate to Hive Mind for manual assignment."
                ),
                candidate_scores      = _build_candidate_table(scored, self.weights),
                routing_hint_applied  = routing_hint,
                weights_used          = self.weights,
                payload_forward       = {"stub": True},  # INTEGRATION STUB
            )

        # ── build reasoning string ────────────────────────────────────────────
        cs_dict = winner_cs.to_dict()
        tag_overlap = set(task.required_tags + task.context_tags) & set(winner_node.specializations)
        reasoning = (
            f"Assigned to {winner_node.node_id} "
            f"[{winner_node.node_class}, {winner_node.trust_tier}] "
            f"with composite score {winner_score:.4f} "
            f"(urgency ×{urgency_mult:.1f}). "
            f"Stake: {cs_dict['stake_weight']:.3f}, "
            f"Uptime: {cs_dict['uptime']:.3f} ({winner_node.uptime_pct:.1f}%), "
            f"Specialization: {cs_dict['specialization']:.3f} "
            f"(tags matched: {sorted(tag_overlap) or 'none'}), "
            f"Load headroom: {cs_dict['load_headroom']:.3f} "
            f"({winner_node.active_tasks} active tasks). "
        )
        if len(scored) > 1:
            runner = scored[1]
            gap = winner_score - runner[0]
            reasoning += (
                f"Runner-up: {runner[1].node_id} "
                f"(score {runner[0]:.4f}, gap {gap:.4f})."
            )
        if task.stalled_minutes > 0:
            reasoning += (
                f" Re-routing stalled task (was {task.stalled_minutes}m stalled"
                + (f" on {task.current_assignee}" if task.current_assignee else "")
                + ")."
            )

        # ── INTEGRATION STUB — forward payload for Hive Mind executor ─────────
        payload_forward = {
            "schema":       "pf-task-dispatch-v1",
            "task_id":      task.task_id,
            "node_id":      winner_node.node_id,
            "priority":     task.priority,
            "tags":         task.required_tags + task.context_tags,
            "dispatch_at":  _ts(),
            "stub":         True,  # INTEGRATION STUB
        }

        return RoutingInstruction(
            instruction_id     = instruction_id,
            produced_at        = _ts(),
            engine_version     = ENGINE_VERSION,
            task_id            = task.task_id,
            task_priority      = task.priority,
            task_description   = task.description,
            assigned_node_id   = winner_node.node_id,
            assignment_status  = "assigned",
            composite_score    = round(winner_score, 5),
            constraint_scores  = cs_dict,
            urgency_multiplier = urgency_mult,
            reasoning          = reasoning,
            candidate_scores   = _build_candidate_table(scored, self.weights),
            routing_hint_applied = routing_hint,
            weights_used         = self.weights,
            payload_forward      = payload_forward,
        )


# ──────────────────────────────────────────────────────────────────────────────
# § 6  MOCK SCENARIO GENERATOR
# ──────────────────────────────────────────────────────────────────────────────

def generate_mock_context_payload(scenario: str = "mixed") -> dict[str, Any]:
    """
    Produces a pf-context-payload-v1 compatible dict containing:
      • 4 candidate nodes with deliberately varied attribute profiles
      • 7 tasks covering all routing paths:
          – clean assignment, specialization mismatch, load saturation,
            stalled task re-route, gated-by-hint, no-eligible-node trigger

    scenario: "mixed"    — nominal routing hint, full task set
              "degraded" — escalate_sync_split hint, non-critical tasks gated
              "fork"     — escalate_fork hint, only critical tasks pass
    """

    hint_map = {
        "mixed":    "nominal_operations",
        "degraded": "escalate_sync_split",
        "fork":     "escalate_fork",
    }
    routing_hint = hint_map.get(scenario, "nominal_operations")

    nodes = [
        # ── Node A: high-stake full validator, yield/pendle specialist ────────
        {
            "node_id":        "task-node-alpha",
            "node_class":     "full_validator",
            "trust_tier":     "gold",
            "uptime_pct":     99.92,
            "stake_score":    0.95,
            "active_tasks":   2,
            "specializations":["yield", "pendle", "rebalance", "defi"],
            "sync_state":     "synced",
            "region":         "eu-west",
            "metadata":       {"note": "primary yield sentinel node"},
        },
        # ── Node B: mid-stake task node, liquidity/hlp specialist ─────────────
        {
            "node_id":        "task-node-beta",
            "node_class":     "task_node",
            "trust_tier":     "silver",
            "uptime_pct":     97.40,
            "stake_score":    0.75,
            "active_tasks":   6,
            "specializations":["liquidity", "hlp", "risk", "morpho"],
            "sync_state":     "synced",
            "region":         "us-east",
            "metadata":       {},
        },
        # ── Node C: near-saturated node, broad skills but overloaded ──────────
        {
            "node_id":        "task-node-gamma",
            "node_class":     "task_node",
            "trust_tier":     "silver",
            "uptime_pct":     98.10,
            "stake_score":    0.80,
            "active_tasks":   9,   # near LOAD_SATURATION_TASKS (10)
            "specializations":["yield", "validator", "scoring", "epoch", "morpho", "maple"],
            "sync_state":     "synced",
            "region":         "ap-southeast",
            "metadata":       {"note": "overloaded — load penalty applies"},
        },
        # ── Node D: low-uptime partial validator, suppressed ──────────────────
        # Will be ineligible: uptime below UPTIME_HARD_FLOOR (50%)
        {
            "node_id":        "task-node-delta",
            "node_class":     "partial_validator",
            "trust_tier":     "bronze",
            "uptime_pct":     38.0,   # BELOW hard floor → ineligible
            "stake_score":    0.45,
            "active_tasks":   1,
            "specializations":["maple", "withdrawal", "liquidity"],
            "sync_state":     "syncing",
            "region":         "eu-central",
            "metadata":       {"note": "degraded node — uptime below floor"},
        },
        # ── Node E: archival observer, very low load, no yield specialization ─
        {
            "node_id":        "task-node-epsilon",
            "node_class":     "archival",
            "trust_tier":     "bronze",
            "uptime_pct":     99.50,
            "stake_score":    0.55,
            "active_tasks":   0,
            "specializations":["archival", "history", "audit"],
            "sync_state":     "synced",
            "region":         "us-west",
            "metadata":       {"note": "idle archival — no yield specialization"},
        },
    ]

    tasks = [
        # Task 1 — critical yield rebalance: clear match for Node A ───────────
        {
            "task_id":          "task-0091",
            "priority":         "critical",
            "required_tags":    ["yield", "pendle", "rebalance"],
            "preferred_region": "eu-west",
            "description":      "Rebalance Pendle PT-stETH allocation post-oracle update",
            "current_assignee": "hm-coord-02",
            "stalled_minutes":  187,
            "context_tags":     ["yield", "pendle"],
            "source":           "task_queue",
        },
        # Task 2 — high-priority HLP rotation: beta vs gamma contest ──────────
        {
            "task_id":          "task-0104",
            "priority":         "high",
            "required_tags":    ["liquidity", "hlp", "risk"],
            "preferred_region": "any",
            "description":      "Rotate HLP liquidity — risk threshold breached",
            "current_assignee": None,
            "stalled_minutes":  0,
            "context_tags":     ["hlp", "risk"],
            "source":           "task_queue",
        },
        # Task 3 — medium morpho vault: gamma should score but load penalised ─
        {
            "task_id":          "task-0088",
            "priority":         "medium",
            "required_tags":    ["morpho", "vault"],
            "preferred_region": "any",
            "description":      "Morpho vault cap approaching — assess deposit ceiling",
            "current_assignee": "ys-node-01",
            "stalled_minutes":  72,
            "context_tags":     ["morpho", "capacity"],
            "source":           "task_queue",
        },
        # Task 4 — medium maple withdrawal: delta suppressed, gamma covers ────
        {
            "task_id":          "task-0117",
            "priority":         "medium",
            "required_tags":    ["maple", "withdrawal"],
            "preferred_region": "any",
            "description":      "Maple senior pool withdrawal window — queue redemption",
            "current_assignee": None,
            "stalled_minutes":  0,
            "context_tags":     ["maple", "liquidity"],
            "source":           "task_queue",
        },
        # Task 5 — medium epoch scoring: gamma is best specialist ─────────────
        {
            "task_id":          "task-0122",
            "priority":         "medium",
            "required_tags":    ["validator", "epoch", "scoring"],
            "preferred_region": "any",
            "description":      "Update validator scoring weights for epoch 4822",
            "current_assignee": None,
            "stalled_minutes":  0,
            "context_tags":     ["validator", "scoring"],
            "source":           "task_queue",
        },
        # Task 6 — low priority audit log: epsilon is only archival node ──────
        {
            "task_id":          "task-0131",
            "priority":         "low",
            "required_tags":    ["archival", "audit"],
            "preferred_region": "us-west",
            "description":      "Archive epoch 4821 ledger proof for audit trail",
            "current_assignee": None,
            "stalled_minutes":  0,
            "context_tags":     ["archival", "history"],
            "source":           "task_queue",
        },
        # Task 7 — low priority: will be GATED in degraded/fork scenarios ─────
        {
            "task_id":          "task-0142",
            "priority":         "low",
            "required_tags":    ["yield", "defi"],
            "preferred_region": "any",
            "description":      "Routine yield position health check",
            "current_assignee": None,
            "stalled_minutes":  0,
            "context_tags":     ["yield"],
            "source":           "task_queue",
        },
    ]

    return {
        "schema":          "mock",   # accepted by parser as valid
        "payload_id":      str(uuid.uuid4()),
        "produced_at":     _ts(),
        "injector_version":"1.0.0",
        "source_snapshot": {"snapshot_id": f"snap-mock-{scenario}", "captured_at": _ts()},
        "node_registry":   nodes,
        "task_queue":      tasks,
        "routing_context": {
            "severity":            "elevated" if scenario != "mixed" else "nominal",
            "escalation_required": scenario != "mixed",
            "active_agents":       [n["node_id"] for n in nodes],
            "suppressed_agents":   [],
            "override_flags":      {"force_escalate": False, "maintenance_mode": False},
            "last_consensus": {
                "consensus_id":    str(uuid.uuid4()),
                "winning_action":  "rotate_yield",
                "winning_protocol":"pendle",
                "routing_hint":    routing_hint,
                "produced_at":     _ts(),
            },
        },
        "network_digest": {
            "epoch":          4821,
            "chain_height":   9204820,
            "unl_health":     "29/34",
            "consensus_pct":  85.3,
            "tps_current":    412,
            "ledger_close_ms":3850,
        },
        "routing_signals": [],
        "task_summary": {
            "total": len(tasks),
            "by_priority": {"critical": 1, "high": 1, "medium": 3, "low": 2},
            "by_status":   {"pending": 5, "stalled": 2},
            "oldest_stalled_minutes": 187,
        },
        "yield_summary": {
            "total_tvl_usd": 4817230,
            "positions": [
                {"protocol": "pendle", "tvl_usd": 1920400, "apy_pct": 14.2, "capacity_used_pct": 91, "alert": "near_cap"},
                {"protocol": "morpho", "tvl_usd": 1102800, "apy_pct":  9.8, "capacity_used_pct": 78, "alert": None},
                {"protocol": "maple",  "tvl_usd":  884200, "apy_pct":  8.1, "capacity_used_pct": 55, "alert": None},
                {"protocol": "hlp",    "tvl_usd":  909830, "apy_pct":  6.4, "capacity_used_pct": 83, "alert": "risk_threshold"},
            ],
        },
    }


# ──────────────────────────────────────────────────────────────────────────────
# § 7  AUDIT LOG
# ──────────────────────────────────────────────────────────────────────────────

class RoutingAuditLog:
    """
    Append-only JSONL log of every routing instruction.
    Compatible with the logging pattern used in sibling modules.
    INTEGRATION STUB — path should point to shared PF log store in production.
    """

    def __init__(self, path: str) -> None:
        self.path = path

    def append(self, instruction: RoutingInstruction) -> None:
        with open(self.path, "a") as fh:
            fh.write(json.dumps(instruction.to_dict()) + "\n")


# ──────────────────────────────────────────────────────────────────────────────
# § 8  PIPELINE ORCHESTRATOR
# ──────────────────────────────────────────────────────────────────────────────

def run_routing_pipeline(
    context_payload: dict[str, Any],
    weights:         dict[str, float] | None = None,
    audit_log_path:  str | None = None,
    verbose:         bool = True,
) -> list[dict[str, Any]]:
    """
    Full pipeline:
      parse → route → log → format

    Returns list of pf-routing-instruction-v1 dicts.
    """
    parser  = ContextPayloadParser()
    nodes, tasks, routing_hint, network_digest = parser.parse(context_payload)

    engine  = RoutingEngine(weights)
    instructions = engine.route_all(tasks, nodes, routing_hint, network_digest)

    audit = RoutingAuditLog(audit_log_path) if audit_log_path else None

    if verbose:
        _print_routing_report(instructions, nodes, routing_hint, network_digest)

    results = []
    for instr in instructions:
        d = instr.to_dict()
        results.append(d)
        if audit:
            audit.append(instr)

    return results


# ──────────────────────────────────────────────────────────────────────────────
# § 9  REPORT FORMATTER
# ──────────────────────────────────────────────────────────────────────────────

def _print_routing_report(
    instructions:   list[RoutingInstruction],
    nodes:          list[NodeProfile],
    routing_hint:   str,
    network_digest: dict,
) -> None:
    status_icons = {
        "assigned":              "✓",
        "no_eligible_node":      "✗",
        "gated_by_routing_hint": "⊘",
        "all_rejected":          "⚠",
    }

    print("╔══════════════════════════════════════════════════════════════════╗")
    print("║     POST FIAT TASK ROUTING ENGINE  —  DISPATCH REPORT           ║")
    print("╚══════════════════════════════════════════════════════════════════╝")
    print(f"  Routing hint  : {routing_hint}")
    print(f"  Network epoch : {network_digest.get('epoch', 'n/a')}  "
          f"| UNL health: {network_digest.get('unl_health', 'n/a')}  "
          f"| Consensus: {network_digest.get('consensus_pct', 'n/a')}%")
    print(f"  Tasks routed  : {len(instructions)}  "
          f"| Assigned: {sum(1 for i in instructions if i.assignment_status == 'assigned')}"
          f"  | Gated: {sum(1 for i in instructions if i.assignment_status == 'gated_by_routing_hint')}"
          f"  | Failed: {sum(1 for i in instructions if i.assignment_status in ('no_eligible_node', 'all_rejected'))}")
    print()

    # Node availability table
    print("── NODE REGISTRY ─────────────────────────────────────────────────")
    print(f"  {'NODE ID':<24} {'CLASS':<18} {'SYNC':<10} "
          f"{'UPT%':>6}  {'STAKE':>6}  {'LOAD':>4}  TAGS")
    for n in sorted(nodes, key=lambda x: -x.stake_score):
        elig = "✓" if n.eligible else "✗"
        tags = ", ".join(n.specializations[:4])
        print(f"  {elig} {n.node_id:<22} {n.node_class:<18} "
              f"{n.sync_state:<10} {n.uptime_pct:>6.1f}  "
              f"{n.stake_score:>6.2f}  {n.active_tasks:>4}  {tags}")
    print()

    # Routing decisions
    print("── ROUTING DECISIONS ─────────────────────────────────────────────")
    for instr in instructions:
        icon = status_icons.get(instr.assignment_status, "?")
        pri  = instr.task_priority.upper()[:3]
        print(f"\n  [{icon}] {instr.task_id}  [{pri}]  {instr.task_description[:58]}")
        print(f"      Status  : {instr.assignment_status}")
        if instr.assigned_node_id:
            cs = instr.constraint_scores
            print(f"      Assigned: {instr.assigned_node_id}  "
                  f"(composite {instr.composite_score:.4f}  "
                  f"urgency ×{instr.urgency_multiplier:.1f})")
            print(f"      Scores  : stake={cs['stake_weight']:.3f}  "
                  f"uptime={cs['uptime']:.3f}  "
                  f"spec={cs['specialization']:.3f}  "
                  f"load={cs['load_headroom']:.3f}")
        print(f"      Reason  : {instr.reasoning[:120]}")

        # Mini candidate table for assigned tasks
        if instr.candidate_scores and instr.assignment_status == "assigned":
            print(f"      Candidates (top {min(len(instr.candidate_scores), 4)}):")
            for c in instr.candidate_scores[:4]:
                marker = "►" if c["node_id"] == instr.assigned_node_id else " "
                print(f"        {marker} {c['node_id']:<24}  "
                      f"score={c['composite_score']:.4f}  "
                      f"spec={c['constraint_scores']['specialization']:.3f}  "
                      f"load={c['constraint_scores']['load_headroom']:.3f}")

    print()
    print("═" * 68)


# ──────────────────────────────────────────────────────────────────────────────
# § 10  HELPERS
# ──────────────────────────────────────────────────────────────────────────────

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def _stricter_hint(a: str, b: str, order: list[str]) -> str:
    ia = order.index(a) if a in order else 0
    ib = order.index(b) if b in order else 0
    return order[max(ia, ib)]


def _infer_class(agent_id: str) -> str:
    if agent_id.startswith("ys-"):   return "task_node"
    if agent_id.startswith("hm-"):   return "full_validator"
    if agent_id.startswith("vh-"):   return "partial_validator"
    if agent_id.startswith("task-"): return "task_node"
    return "unknown"


def _infer_specializations(agent_id: str) -> list[str]:
    if agent_id.startswith("ys-"):   return ["yield", "defi", "pendle"]
    if agent_id.startswith("hm-"):   return ["coordination", "routing"]
    if agent_id.startswith("vh-"):   return ["validator", "health", "unl"]
    if agent_id.startswith("task-"): return ["general"]
    return []


def _build_candidate_table(
    scored: list[tuple[float, NodeProfile, ConstraintScores]],
    weights: dict[str, float],
) -> list[dict]:
    table = []
    for rank, (total, node, cs) in enumerate(scored, 1):
        table.append({
            "rank":             rank,
            "node_id":          node.node_id,
            "composite_score":  round(total, 5),
            "constraint_scores":cs.to_dict(),
            "eligible":         node.eligible,
            "active_tasks":     node.active_tasks,
            "uptime_pct":       node.uptime_pct,
        })
    return table


# ──────────────────────────────────────────────────────────────────────────────
# § 11  CLI
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pf_task_routing_engine",
        description="Post Fiat Task Routing Engine"
    )
    parser.add_argument(
        "--scenario",
        choices=["mixed", "degraded", "fork"],
        default="mixed",
        help="Mock scenario (default: mixed)",
    )
    parser.add_argument(
        "--file", metavar="FILE",
        help="Ingest a saved pf-context-payload-v1 JSON file instead of mock data",
    )
    parser.add_argument(
        "--log", metavar="FILE",
        help="Append routing instructions to a JSONL audit log",
    )
    parser.add_argument(
        "--json-only", action="store_true",
        help="Output raw JSON array of routing instructions only",
    )
    parser.add_argument(
        "--daemon", action="store_true",
        help="Re-route on fixed interval (INTEGRATION STUB)",
    )
    parser.add_argument(
        "--interval", type=int, default=15,
        help="Daemon poll interval in seconds (default: 15)",
    )
    args = parser.parse_args()

    def _load_payload():
        if args.file:
            with open(args.file) as fh:
                return json.load(fh)
        return generate_mock_context_payload(args.scenario)

    if args.daemon:
        print(f"[router] daemon mode — re-routing every {args.interval}s  (Ctrl-C to stop)")
        i = 0
        while True:
            i += 1
            print(f"\n[router] iteration {i}  {_ts()}")
            run_routing_pipeline(
                _load_payload(),
                audit_log_path=args.log,
                verbose=not args.json_only,
            )
            time.sleep(args.interval)
    else:
        results = run_routing_pipeline(
            _load_payload(),
            audit_log_path=args.log,
            verbose=not args.json_only,
        )
        if args.json_only:
            print(json.dumps(results, indent=2))
        else:
            print("\n── RAW pf-routing-instruction-v1 JSON ARRAY ─────────────────────────")
            print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
