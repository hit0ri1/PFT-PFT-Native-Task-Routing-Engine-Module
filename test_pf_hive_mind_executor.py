#!/usr/bin/env python3
"""
test_pf_hive_mind_executor.py
─────────────────────────────
Test suite for pf_hive_mind_executor.py — 55 assertions across 11 groups.

T01  Full-stack simulation (mixed) — all tasks reach terminal state
T02  State machine — valid and invalid transitions
T03  Idempotency — duplicate instruction_id is a no-op
T04  Ineligible instructions — gated/unassigned never ingested
T05  Timeout escalation — tasks forced to TIMED_OUT after deadline
T06  Reroute logic — reroute signals emitted, max attempts enforced
T07  Node availability registry — load tracking and suppression
T08  Receipt schema — all required fields present on each transition
T09  Ledger persistence — receipts written to JSONL
T10  Summary metrics — completion/failure rates correct
T11  Degraded + fork scenarios — gated tasks not ingested
"""

import json
import os
import sys
import time
import uuid

from pf_hive_mind_executor import (
    HiveMindExecutor,
    TaskRecord,
    TaskState,
    TaskStateMachine,
    ExecutionReceipt,
    TaskLedger,
    NodeAvailabilityRegistry,
    VALID_TRANSITIONS,
    TERMINAL_STATES,
    MAX_REROUTE_ATTEMPTS,
    run_full_stack_simulation,
    _ts,
    DEFAULT_LEDGER_PATH,
)

PASS = "✓ PASS"
FAIL = "✗ FAIL"
results: list[tuple[str, str, str]] = []
TEST_LEDGER = "/tmp/test_pf_ledger.jsonl"


def check(tid: str, desc: str, cond: bool) -> None:
    status = PASS if cond else FAIL
    results.append((tid, desc, status))
    print(f"  [{status}] {'  ' if cond else '!!'} {tid}: {desc}")


def _instr(
    task_id="t-001", priority="medium", node="node-01",
    status="assigned", instruction_id=None,
) -> dict:
    return {
        "schema":           "pf-routing-instruction-v1",
        "instruction_id":   instruction_id or str(uuid.uuid4()),
        "task_id":          task_id,
        "task_priority":    priority,
        "task_description": f"test task {task_id}",
        "assigned_node_id": node,
        "assignment_status":status,
        "composite_score":  0.80,
        "constraint_scores":{},
    }


def _record(
    task_id="t-001", priority="medium", node="node-01",
    state=TaskState.QUEUED,
) -> TaskRecord:
    r = TaskRecord(
        task_id=task_id, instruction_id=str(uuid.uuid4()),
        priority=priority, description="test",
        assigned_node_id=node, queued_at=_ts(),
    )
    r.state = state
    return r


sm = TaskStateMachine()


# ──────────────────────────────────────────────────────────────────────────────
# T01  Full-stack simulation (mixed)
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T01  Full-stack simulation (mixed scenario) ───")

result = run_full_stack_simulation("mixed", ledger_path=TEST_LEDGER, verbose=False)
summary = result["summary"]
tc = summary["task_counts"]
receipts_all = result["receipts"]
records_all  = result["task_records"]

check("T01-a", "simulation returns summary dict",
      "task_counts" in summary)
check("T01-b", "all ingested tasks reach terminal state",
      tc["in_flight"] == 0)
check("T01-c", "at least 1 task completed",
      tc["completed"] >= 1)
check("T01-d", "receipts emitted > 0",
      summary["receipts_emitted"] > 0)
check("T01-e", "completion_pct + failure_pct <= 100",
      summary["rates"]["completion_pct"] + summary["rates"]["failure_pct"] <= 100.0)
check("T01-f", "every task record has a state",
      all("state" in r for r in records_all))
check("T01-g", "every task record state is a valid TaskState value",
      all(r["state"] in [s.value for s in TaskState] for r in records_all))
check("T01-h", "receipts list present in result",
      isinstance(receipts_all, list))
check("T01-i", "executor_version in summary",
      summary.get("executor_version") == "1.0.0")


# ──────────────────────────────────────────────────────────────────────────────
# T02  State machine transitions
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T02  State machine transitions ───")

# Valid: QUEUED → DISPATCHED
r = _record(state=TaskState.QUEUED)
receipt = sm.transition(r, TaskState.DISPATCHED, "test")
check("T02-a", "QUEUED → DISPATCHED succeeds",
      r.state == TaskState.DISPATCHED)
check("T02-b", "dispatched_at set after transition",
      bool(r.dispatched_at))

# Valid chain: DISPATCHED → ACKNOWLEDGED → RUNNING → COMPLETED
sm.transition(r, TaskState.ACKNOWLEDGED, "ack")
sm.transition(r, TaskState.RUNNING, "started")
receipt_done = sm.transition(r, TaskState.COMPLETED, "done")
check("T02-c", "full happy path reaches COMPLETED",
      r.state == TaskState.COMPLETED)
check("T02-d", "receipts list grows with each transition",
      len(r.receipts) == 4)

# Invalid: COMPLETED → DISPATCHED should raise
try:
    sm.transition(r, TaskState.DISPATCHED, "illegal")
    raised = False
except ValueError:
    raised = True
check("T02-e", "COMPLETED → DISPATCHED raises ValueError",
      raised)

# All terminal states reject further transitions
for terminal in TERMINAL_STATES:
    rt = _record(state=terminal)
    allowed_next = VALID_TRANSITIONS.get(terminal, set())
    check(f"T02-f-{terminal.value}", f"terminal {terminal.value} has empty transition set",
          len(allowed_next) == 0)


# ──────────────────────────────────────────────────────────────────────────────
# T03  Idempotency
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T03  Idempotency — duplicate instruction_id ───")

executor3 = HiveMindExecutor(ledger_path=TEST_LEDGER, verbose=False)
instr_id = str(uuid.uuid4())
instr_a  = _instr(task_id="idem-001", instruction_id=instr_id)
instr_b  = _instr(task_id="idem-001", instruction_id=instr_id)  # exact duplicate

accepted_first  = executor3.ingest_instructions([instr_a])
accepted_second = executor3.ingest_instructions([instr_b])

check("T03-a", "first ingestion accepted",
      len(accepted_first) == 1)
check("T03-b", "duplicate instruction_id → not accepted",
      len(accepted_second) == 0)
check("T03-c", "registry contains exactly 1 record",
      len(executor3._registry) == 1)


# ──────────────────────────────────────────────────────────────────────────────
# T04  Ineligible instructions skipped
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T04  Ineligible instructions ───")

executor4 = HiveMindExecutor(ledger_path=TEST_LEDGER, verbose=False)
instructions4 = [
    _instr(task_id="bad-schema",  status="assigned")   | {"schema": "garbage"},
    _instr(task_id="gated-01",    status="gated_by_routing_hint"),
    _instr(task_id="no-node-01",  status="no_eligible_node"),
    _instr(task_id="rejected-01", status="all_rejected"),
    _instr(task_id="good-01",     status="assigned"),
]
accepted4 = executor4.ingest_instructions(instructions4)

check("T04-a", "only 1 of 5 instructions accepted (only good-01)",
      len(accepted4) == 1 and "good-01" in accepted4)
check("T04-b", "bad schema skipped",
      "bad-schema" not in executor4._registry)
check("T04-c", "gated status skipped",
      "gated-01" not in executor4._registry)


# ──────────────────────────────────────────────────────────────────────────────
# T05  Timeout behaviour
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T05  Timeout escalation ───")

executor5 = HiveMindExecutor(ledger_path=TEST_LEDGER, verbose=False)
executor5.ingest_instructions([_instr(task_id="timeout-task", priority="low")])

# run_until_settled with very short timeout → forces TIMED_OUT
executor5.run_until_settled(timeout_s=0.01, tick_interval=0.001)

rec5 = executor5._registry.get("timeout-task")
check("T05-a", "task reaches terminal state after forced timeout",
      rec5 and rec5.state in TERMINAL_STATES)
check("T05-b", "task is not in QUEUED state after force",
      rec5 and rec5.state != TaskState.QUEUED)


# ──────────────────────────────────────────────────────────────────────────────
# T06  Reroute logic
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T06  Reroute logic ───")

# Simulate reroute: manually transition to REROUTE, then let executor handle
executor6 = HiveMindExecutor(ledger_path=TEST_LEDGER, verbose=False)
executor6.ingest_instructions([_instr(task_id="reroute-task", priority="medium")])
rec6 = executor6._registry["reroute-task"]

# Force into DISPATCHED then REROUTE
sm.transition(rec6, TaskState.DISPATCHED, "test")
rec6.failure_reason = "test_reroute"
receipt_rr = sm.transition(rec6, TaskState.REROUTE, "test_reroute")
rec6.reroute_count += 1

check("T06-a", "DISPATCHED → REROUTE is valid",
      rec6.state == TaskState.REROUTE)

# Advance through reroute — should emit REROUTE → QUEUED
receipts6 = executor6._advance(rec6)
check("T06-b", "reroute emits a receipt",
      len(receipts6) >= 1)
check("T06-c", "after reroute advance, task transitions to QUEUED",
      rec6.state == TaskState.QUEUED)

# Exhaust reroute attempts
rec6.reroute_count = MAX_REROUTE_ATTEMPTS
sm.transition(rec6, TaskState.DISPATCHED, "pre-exhaust")
sm.transition(rec6, TaskState.REROUTE, "exhaust-test")
receipts_exhaust = executor6._advance(rec6)
check("T06-d", "exhausted reroute → FAILED",
      rec6.state == TaskState.FAILED)


# ──────────────────────────────────────────────────────────────────────────────
# T07  Node availability registry
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T07  Node availability registry ───")

reg = NodeAvailabilityRegistry()
reg.register_dispatch("node-alpha")
reg.register_dispatch("node-alpha")
reg.register_dispatch("node-beta")

check("T07-a", "active count for node-alpha == 2",
      reg.active_count("node-alpha") == 2)
check("T07-b", "active count for node-beta == 1",
      reg.active_count("node-beta") == 1)
check("T07-c", "unknown node active count == 0",
      reg.active_count("node-gamma") == 0)

reg.register_completion("node-alpha")
check("T07-d", "completion decrements count",
      reg.active_count("node-alpha") == 1)

reg.register_completion("node-alpha")
reg.register_completion("node-alpha")  # over-decrement
check("T07-e", "count never goes below 0",
      reg.active_count("node-alpha") == 0)

reg.suppress("node-beta")
check("T07-f", "suppressed node is not available",
      not reg.is_available("node-beta"))
check("T07-g", "non-suppressed node is available",
      reg.is_available("node-alpha"))


# ──────────────────────────────────────────────────────────────────────────────
# T08  Receipt schema
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T08  Receipt schema fields ───")

required_receipt_fields = [
    "schema", "receipt_id", "produced_at", "executor_version",
    "task_id", "instruction_id", "assigned_node_id", "priority",
    "from_state", "to_state", "transition_reason", "elapsed_s",
]

# Use receipts from T01 simulation
if receipts_all:
    sample_receipt = receipts_all[0]
    check("T08-a", "all required fields present in receipt",
          all(f in sample_receipt for f in required_receipt_fields))
    check("T08-b", "schema == pf-execution-receipt-v1",
          sample_receipt["schema"] == "pf-execution-receipt-v1")
    check("T08-c", "elapsed_s is a non-negative float",
          isinstance(sample_receipt["elapsed_s"], (int, float))
          and sample_receipt["elapsed_s"] >= 0)
    check("T08-d", "receipt_id is unique across all receipts",
          len({r["receipt_id"] for r in receipts_all}) == len(receipts_all))
else:
    check("T08-a", "receipts available from T01", False)
    check("T08-b", "schema check skipped", False)
    check("T08-c", "elapsed_s check skipped", False)
    check("T08-d", "uniqueness check skipped", False)


# ──────────────────────────────────────────────────────────────────────────────
# T09  Ledger persistence
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T09  Ledger persistence ───")

ledger9_path = "/tmp/test_ledger9.jsonl"
if os.path.exists(ledger9_path):
    os.remove(ledger9_path)

exec9 = HiveMindExecutor(ledger_path=ledger9_path, verbose=False)
exec9.ingest_instructions([_instr(task_id="ledger-task", priority="critical")])
exec9.run_until_settled(timeout_s=30.0, tick_interval=0.3)

ledger9 = TaskLedger(ledger9_path)
entries = ledger9.read_all()

check("T09-a", "ledger file created",
      os.path.exists(ledger9_path))
check("T09-b", "ledger has entries",
      len(entries) > 0)
check("T09-c", "at least one entry has task_id == ledger-task",
      any(e.get("task_id") == "ledger-task" for e in entries))
check("T09-d", "task_snapshot entry present in ledger",
      any(e.get("_type") == "task_snapshot" for e in entries))
check("T09-e", "all entries are valid JSON dicts",
      all(isinstance(e, dict) for e in entries))


# ──────────────────────────────────────────────────────────────────────────────
# T10  Summary metrics
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T10  Summary metrics ───")

# Controlled run: 2 tasks, both complete
exec10 = HiveMindExecutor(ledger_path=TEST_LEDGER, verbose=False)
exec10.ingest_instructions([
    _instr(task_id="m-001", priority="critical"),
    _instr(task_id="m-002", priority="high"),
])
exec10.run_until_settled(timeout_s=30.0, tick_interval=0.2)
sum10 = exec10.get_summary()

check("T10-a", "total == 2",
      sum10["task_counts"]["total"] == 2)
check("T10-b", "in_flight == 0 after settled",
      sum10["task_counts"]["in_flight"] == 0)
check("T10-c", "completion_pct + failure_pct == 100.0",
      abs(sum10["rates"]["completion_pct"] + sum10["rates"]["failure_pct"] - 100.0) < 0.1)
check("T10-d", "receipts_emitted > 0",
      sum10["receipts_emitted"] > 0)
check("T10-e", "summary has stub flag (INTEGRATION STUB marker)",
      sum10.get("stub") is True)


# ──────────────────────────────────────────────────────────────────────────────
# T11  Degraded and fork scenarios
# ──────────────────────────────────────────────────────────────────────────────
print("\n─── T11  Degraded and fork scenarios ───")

result_deg = run_full_stack_simulation("degraded", ledger_path=TEST_LEDGER, verbose=False)
result_fork = run_full_stack_simulation("fork",    ledger_path=TEST_LEDGER, verbose=False)

gated_deg  = [i for i in result_deg["instructions"]
              if i.get("assignment_status") == "gated_by_routing_hint"]
gated_fork = [i for i in result_fork["instructions"]
              if i.get("assignment_status") == "gated_by_routing_hint"]

check("T11-a", "degraded scenario: some tasks are gated (not ingested)",
      len(gated_deg) > 0)
check("T11-b", "fork scenario: more tasks gated than degraded",
      len(gated_fork) >= len(gated_deg))
check("T11-c", "degraded executor: in_flight == 0 after settling",
      result_deg["summary"]["task_counts"]["in_flight"] == 0)
check("T11-d", "fork executor: in_flight == 0 after settling",
      result_fork["summary"]["task_counts"]["in_flight"] == 0)
check("T11-e", "fork scenario: only critical tasks present in task_records",
      all(
          r["priority"] == "critical"
          for r in result_fork["task_records"]
      ))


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
