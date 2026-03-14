#!/usr/bin/env python3
"""
test_pf_task_routing_engine.py
──────────────────────────────
Test suite for pf_task_routing_engine.py — 60 assertions across 12 groups.

T01  Mixed scenario end-to-end — 7 tasks, correct assignments
T02  Degraded scenario — medium/low tasks gated by routing hint
T03  Fork scenario — only critical tasks pass the gate
T04  Specialization scoring — Jaccard + partial bonus
T05  Uptime sigmoid shape — scoring curve properties
T06  Load headroom exponential decay
T07  Stake weight with trust tier modifier
T08  Tie-breaking determinism — same score → stable winner
T09  Ineligible nodes — suppressed, offline, below uptime floor
T10  Weights validation — must sum to 1.0
T11  Intake parser fallback — active_agents list → NodeProfile
T12  Routing instruction schema fields present
"""

import json
import math
import sys
import uuid

from pf_task_routing_engine import (
    generate_mock_context_payload,
    run_routing_pipeline,
    ContextPayloadParser,
    RoutingEngine,
    NodeScorer,
    NodeProfile,
    TaskRequest,
    ConstraintScores,
    DEFAULT_WEIGHTS,
    UPTIME_HARD_FLOOR,
    LOAD_SATURATION_TASKS,
    NODE_CLASS_STAKE,
    ROUTING_HINT_PRIORITY_GATE,
    _stricter_hint,
    _ts,
)

PASS = "✓ PASS"
FAIL = "✗ FAIL"
results: list[tuple[str, str, str]] = []


def check(tid: str, desc: str, cond: bool) -> None:
    status = PASS if cond else FAIL
    results.append((tid, desc, status))
    print(f"  [{status}] {'  ' if cond else '!!'} {tid}: {desc}")


def _node(**kw) -> NodeProfile:
    defaults = dict(
        node_id="n-test", node_class="task_node", trust_tier="silver",
        uptime_pct=99.0, stake_score=0.80, active_tasks=0,
        specializations=[], sync_state="synced", suppressed=False,
    )
    defaults.update(kw)
    return NodeProfile(**defaults)


def _task(**kw) -> TaskRequest:
    defaults = dict(
        task_id="t-test", priority="medium",
        required_tags=[], context_tags=[], description="test",
    )
    defaults.update(kw)
    return TaskRequest(**defaults)


scorer = NodeScorer()


# ──────────────────────────────────────────────────────────────────────────────
# T01  Mixed scenario — end-to-end
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T01  Mixed scenario end-to-end ───")
payload_m = generate_mock_context_payload("mixed")
results_m = run_routing_pipeline(payload_m, verbose=False)

assigned_m = [r for r in results_m if r["assignment_status"] == "assigned"]
gated_m    = [r for r in results_m if r["assignment_status"] == "gated_by_routing_hint"]

check("T01-a", "7 routing instructions produced",
      len(results_m) == 7)
check("T01-b", "task-0091 (critical yield/pendle) assigned to task-node-alpha",
      next((r["assigned_node_id"] for r in results_m if r["task_id"] == "task-0091"), None)
      == "task-node-alpha")
check("T01-c", "task-0104 (hlp/risk) assigned to task-node-beta (specialist)",
      next((r["assigned_node_id"] for r in results_m if r["task_id"] == "task-0104"), None)
      == "task-node-beta")
check("T01-d", "task-0131 (archival/audit) assigned to task-node-epsilon",
      next((r["assigned_node_id"] for r in results_m if r["task_id"] == "task-0131"), None)
      == "task-node-epsilon")
check("T01-e", "no tasks gated in nominal_operations scenario",
      len(gated_m) == 0)
check("T01-f", "all assigned tasks have composite_score > 0",
      all(r["composite_score"] > 0 for r in assigned_m))
check("T01-g", "task-0091 reasoning mentions stalled re-routing",
      "stalled" in next(r["reasoning"] for r in results_m if r["task_id"] == "task-0091").lower())
check("T01-h", "each instruction has schema pf-routing-instruction-v1",
      all(r["schema"] == "pf-routing-instruction-v1" for r in results_m))
check("T01-i", "task-delta (low uptime) never appears as assigned_node_id",
      all(r.get("assigned_node_id") != "task-node-delta" for r in results_m))


# ──────────────────────────────────────────────────────────────────────────────
# T02  Degraded scenario — medium/low gated
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T02  Degraded scenario (escalate_sync_split) ───")
payload_d = generate_mock_context_payload("degraded")
results_d = run_routing_pipeline(payload_d, verbose=False)

gated_d = [r for r in results_d if r["assignment_status"] == "gated_by_routing_hint"]
allowed_hint = ROUTING_HINT_PRIORITY_GATE["escalate_sync_split"]

check("T02-a", "low-priority task-0131 is gated",
      any(r["task_id"] == "task-0131" and r["assignment_status"] == "gated_by_routing_hint"
          for r in results_d))
check("T02-b", "low-priority task-0142 is gated",
      any(r["task_id"] == "task-0142" and r["assignment_status"] == "gated_by_routing_hint"
          for r in results_d))
check("T02-c", "critical task-0091 is NOT gated",
      any(r["task_id"] == "task-0091" and r["assignment_status"] == "assigned"
          for r in results_d))
check("T02-d", "gated instructions have routing_hint_applied set",
      all(r.get("routing_hint_applied") for r in gated_d))
check("T02-e", "gated task reasoning mentions routing_hint",
      all("routing_hint" in r["reasoning"].lower() for r in gated_d))


# ──────────────────────────────────────────────────────────────────────────────
# T03  Fork scenario — only critical passes
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T03  Fork scenario (escalate_fork) ───")
payload_f = generate_mock_context_payload("fork")
results_f = run_routing_pipeline(payload_f, verbose=False)

gated_f    = [r for r in results_f if r["assignment_status"] == "gated_by_routing_hint"]
assigned_f = [r for r in results_f if r["assignment_status"] == "assigned"]

check("T03-a", "only critical tasks assigned in fork scenario",
      all(r["task_priority"] == "critical" for r in assigned_f))
check("T03-b", "exactly 6 tasks gated (high/medium/low blocked)",
      len(gated_f) == 6)
check("T03-c", "task-0091 (critical) still assigned",
      any(r["task_id"] == "task-0091" and r["assignment_status"] == "assigned"
          for r in results_f))


# ──────────────────────────────────────────────────────────────────────────────
# T04  Specialization scoring
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T04  Specialization scoring ───")

# Full match: all required tags present
n_full  = _node(specializations=["yield", "pendle", "rebalance"])
t_full  = _task(required_tags=["yield", "pendle", "rebalance"])
s_full  = scorer._score_specialization(t_full, n_full)

# Partial match: 1 of 3 tags
n_part  = _node(specializations=["yield", "morpho"])
t_part  = _task(required_tags=["yield", "pendle", "rebalance"])
s_part  = scorer._score_specialization(t_part, n_part)

# No match
n_none  = _node(specializations=["archival", "audit"])
t_none  = _task(required_tags=["yield", "pendle", "rebalance"])
s_none  = scorer._score_specialization(t_none, n_none)

# No requirement — neutral
n_any   = _node(specializations=["anything"])
t_noq   = _task(required_tags=[])
s_noq   = scorer._score_specialization(t_noq, n_any)

check("T04-a", "full match scores > partial match",
      s_full > s_part)
check("T04-b", "partial match scores > no match",
      s_part > s_none)
check("T04-c", "no match scores 0.0",
      s_none == 0.0)
check("T04-d", "no requirement → neutral score 0.5",
      s_noq == 0.50)
check("T04-e", "full match score in (0.5, 1.0]",
      0.5 < s_full <= 1.0)
check("T04-f", "no-specialization node scores 0.0 on any requirement",
      scorer._score_specialization(_task(required_tags=["yield"]), _node(specializations=[])) == 0.0)


# ──────────────────────────────────────────────────────────────────────────────
# T05  Uptime sigmoid shape
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T05  Uptime sigmoid ───")

scores = {u: scorer._score_uptime(_node(uptime_pct=u)) for u in [100, 99, 95, 90, 80, 70, 50]}

check("T05-a", "uptime 100% → score > 0.99",
      scores[100] > 0.99)
check("T05-b", "uptime 90% → score > 0.90",
      scores[90] > 0.90)
check("T05-c", "uptime 80% → score < 0.40",
      scores[80] < 0.40)
check("T05-d", "uptime 70% → score < 0.05",
      scores[70] < 0.05)
check("T05-e", "monotonically decreasing with uptime",
      scores[100] > scores[99] > scores[95] > scores[90] > scores[80] > scores[70])


# ──────────────────────────────────────────────────────────────────────────────
# T06  Load headroom
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T06  Load headroom ───")

h0  = scorer._score_load(_node(active_tasks=0))
h3  = scorer._score_load(_node(active_tasks=3))
h5  = scorer._score_load(_node(active_tasks=5))
h10 = scorer._score_load(_node(active_tasks=10))
h15 = scorer._score_load(_node(active_tasks=15))

check("T06-a", "idle node (0 tasks) → headroom near 1.0",
      abs(h0 - 1.0) < 0.01)
check("T06-b", "saturated node (10 tasks) → headroom < 0.15",
      h10 < 0.15)
check("T06-c", "overloaded (15 tasks) → headroom < saturated",
      h15 < h10)
check("T06-d", "monotonically decreasing",
      h0 > h3 > h5 > h10 > h15)
check("T06-e", "headroom always > 0 (never exactly zero)",
      h15 > 0.0)


# ──────────────────────────────────────────────────────────────────────────────
# T07  Stake weight with trust tier
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T07  Stake + trust tier ───")

n_gold   = _node(stake_score=0.80, trust_tier="gold")
n_silver = _node(stake_score=0.80, trust_tier="silver")
n_bronze = _node(stake_score=0.80, trust_tier="bronze")

s_gold   = scorer._score_stake(n_gold)
s_silver = scorer._score_stake(n_silver)
s_bronze = scorer._score_stake(n_bronze)

check("T07-a", "gold > silver > bronze at same raw stake",
      s_gold > s_silver > s_bronze)
check("T07-b", "silver tier == raw stake score",
      abs(s_silver - 0.80) < 0.001)
check("T07-c", "stake score capped at 1.0",
      scorer._score_stake(_node(stake_score=1.0, trust_tier="gold")) <= 1.0)


# ──────────────────────────────────────────────────────────────────────────────
# T08  Tie-breaking determinism
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T08  Tie-breaking determinism ───")

# Two identical nodes, different IDs — should always resolve same winner
n_aa = _node(node_id="node-aaa", stake_score=0.80, uptime_pct=99.0, active_tasks=2,
             specializations=["yield"], sync_state="synced")
n_bb = _node(node_id="node-bbb", stake_score=0.80, uptime_pct=99.0, active_tasks=2,
             specializations=["yield"], sync_state="synced")
t_tie = _task(required_tags=["yield"])

engine = RoutingEngine()
instr1 = engine._route_one(t_tie, [n_aa, n_bb], "nominal_operations", {"critical","high","medium","low"}, {})
instr2 = engine._route_one(t_tie, [n_bb, n_aa], "nominal_operations", {"critical","high","medium","low"}, {})

check("T08-a", "winner is same regardless of input order",
      instr1.assigned_node_id == instr2.assigned_node_id)
check("T08-b", "tie-broken winner is one of the two candidates and stable",
      instr1.assigned_node_id in ("node-aaa", "node-bbb"))
check("T08-c", "repeated calls produce same result (deterministic)",
      engine._route_one(t_tie, [n_aa, n_bb], "nominal_operations", {"critical","high","medium","low"}, {}).assigned_node_id
      == instr1.assigned_node_id)


# ──────────────────────────────────────────────────────────────────────────────
# T09  Ineligible nodes
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T09  Ineligible node gates ───")

n_suppressed = _node(node_id="n-sup",     suppressed=True)
n_offline    = _node(node_id="n-off",     sync_state="offline")
n_diverged   = _node(node_id="n-div",     sync_state="diverged")
n_low_up     = _node(node_id="n-low",     uptime_pct=UPTIME_HARD_FLOOR - 1)

check("T09-a", "suppressed node → not eligible",
      not n_suppressed.eligible)
check("T09-b", "offline node → not eligible",
      not n_offline.eligible)
check("T09-c", "diverged node → not eligible",
      not n_diverged.eligible)
check("T09-d", f"uptime below {UPTIME_HARD_FLOOR}% → not eligible",
      not n_low_up.eligible)

# All ineligible → no_eligible_node status
t_any = _task(priority="critical")
instr_none = engine._route_one(
    t_any, [n_suppressed, n_offline, n_diverged, n_low_up],
    "nominal_operations", {"critical", "high", "medium", "low"}, {}
)
check("T09-e", "all ineligible → assignment_status == no_eligible_node",
      instr_none.assignment_status == "no_eligible_node")


# ──────────────────────────────────────────────────────────────────────────────
# T10  Weight validation
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T10  Weight validation ───")

check("T10-a", "DEFAULT_WEIGHTS sum to 1.0",
      abs(sum(DEFAULT_WEIGHTS.values()) - 1.0) < 0.001)

try:
    RoutingEngine({"stake_weight": 0.5, "uptime": 0.5, "specialization": 0.5, "load_headroom": 0.5})
    raised = False
except ValueError:
    raised = True
check("T10-b", "weights summing to > 1.0 raise ValueError",
      raised)

# Custom valid weights
custom = {"stake_weight": 0.40, "uptime": 0.30, "specialization": 0.20, "load_headroom": 0.10}
custom_engine = RoutingEngine(custom)
check("T10-c", "custom weights accepted if sum == 1.0",
      custom_engine.weights == custom)


# ──────────────────────────────────────────────────────────────────────────────
# T11  Intake parser fallback path
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T11  Intake parser fallback ───")

fallback_payload = {
    "schema": "pf-context-payload-v1",
    "routing_context": {
        "severity": "nominal",
        "escalation_required": False,
        "active_agents": ["ys-node-01", "hm-coord-02", "task-node-01"],
        "suppressed_agents": ["ys-node-99"],
        "override_flags": {},
        "last_consensus": {"routing_hint": "nominal_operations"},
    },
    "network_digest": {},
    "routing_signals": [],
    "task_summary": {},
    "yield_summary": {"positions": [{"protocol": "pendle", "tvl_usd": 1000, "apy_pct": 9.0,
                                     "capacity_used_pct": 50, "alert": None}]},
}
parser = ContextPayloadParser()
nodes_fb, tasks_fb, hint_fb, _ = parser.parse(fallback_payload)

check("T11-a", "fallback produces NodeProfiles for active_agents",
      len(nodes_fb) >= 3)
check("T11-b", "yield protocol stub node created (pendle)",
      any(n.node_id == "yield-specialist-pendle" for n in nodes_fb))
check("T11-c", "hint resolved from last_consensus",
      hint_fb == "nominal_operations")
check("T11-d", "fallback produces empty task list (no task_queue section)",
      len(tasks_fb) == 0)

# Schema mismatch raises
try:
    parser.parse({"schema": "garbage"})
    schema_raised = False
except ValueError:
    schema_raised = True
check("T11-e", "unsupported schema raises ValueError",
      schema_raised)


# ──────────────────────────────────────────────────────────────────────────────
# T12  Routing instruction schema fields
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T12  Routing instruction schema fields ───")

sample = results_m[0]
required_fields = [
    "schema", "instruction_id", "produced_at", "engine_version",
    "task_id", "task_priority", "task_description",
    "assigned_node_id", "assignment_status",
    "composite_score", "constraint_scores", "urgency_multiplier",
    "reasoning", "candidate_scores",
    "routing_hint_applied", "weights_used", "payload_forward",
]
constraint_dims = ["stake_weight", "uptime", "specialization", "load_headroom"]

check("T12-a", "all required top-level fields present",
      all(f in sample for f in required_fields))
check("T12-b", "constraint_scores has all 4 dimensions",
      all(d in sample["constraint_scores"] for d in constraint_dims))
check("T12-c", "weights_used matches DEFAULT_WEIGHTS",
      sample["weights_used"] == DEFAULT_WEIGHTS)
check("T12-d", "payload_forward is a dict",
      isinstance(sample["payload_forward"], dict))
check("T12-e", "candidate_scores is a list",
      isinstance(sample["candidate_scores"], list))
check("T12-f", "instruction_id is unique across all 7 results",
      len({r["instruction_id"] for r in results_m}) == 7)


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
