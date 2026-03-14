#!/usr/bin/env python3
"""
pf_hive_mind_executor.py
────────────────────────
Post Fiat Protocol — Hive Mind Task Executor v1.0

═══════════════════════════════════════════════════════════════════════
POSITION IN THE COORDINATION STACK  (this module completes the stack)
═══════════════════════════════════════════════════════════════════════

  [pf_network_health_oracle.py]      Layer 1 — UNL telemetry → network health
            │  pf-network-health-v1
            ▼
  [pf_context_injector.py]           Layer 2 — global state → routing signals
            │  pf-context-payload-v1
            ▼
  [pf_task_routing_engine.py]        Layer 3 — deterministic node assignment
            │  pf-routing-instruction-v1
            ▼
  [pf_signal_arbiter.py]             Layer 4 — multi-agent conflict resolution
            │  pf-consensus-action-v1
            ▼
  [pf_hive_mind_executor.py]    ◄─── YOU ARE HERE  (Layer 5 — final dispatch)
            │  pf-execution-receipt-v1
            ▼
  [Task State Ledger / Feedback loop back to Layer 1]

═══════════════════════════════════════════════════════════════════════

Responsibilities:
  1. Ingest pf-routing-instruction-v1 payloads from the Routing Engine
  2. Validate the instruction against current node availability
  3. Dispatch the task to the assigned node (INTEGRATION STUB — live RPC)
  4. Track task lifecycle: QUEUED → DISPATCHED → ACKNOWLEDGED →
                           RUNNING → COMPLETED | FAILED | TIMED_OUT
  5. Maintain an append-only task state ledger (JSONL)
  6. Emit pf-execution-receipt-v1 on each state transition
  7. Detect stalled tasks and emit re-route signals back to Layer 3
  8. Expose a summary status report for the Hive Mind dashboard

Design principles:
  • Pure stdlib — zero third-party dependencies
  • All live RPC / WebSocket calls are INTEGRATION STUB
  • Deterministic state machine — each transition has explicit guard conditions
  • Idempotent dispatch — duplicate instruction_id is a no-op
  • Append-only ledger compatible with Yield Sentinel / Signal Arbiter logs
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone, timedelta
from enum import Enum
from typing import Any

# ──────────────────────────────────────────────────────────────────────────────
# § 1  CONSTANTS
# ──────────────────────────────────────────────────────────────────────────────

EXECUTOR_VERSION = "1.0.0"

# Task state machine — valid transitions defined in § 4
class TaskState(str, Enum):
    QUEUED       = "QUEUED"
    DISPATCHED   = "DISPATCHED"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    RUNNING      = "RUNNING"
    COMPLETED    = "COMPLETED"
    FAILED       = "FAILED"
    TIMED_OUT    = "TIMED_OUT"
    CANCELLED    = "CANCELLED"
    REROUTE      = "REROUTE"       # re-injected to Layer 3

# Terminal states — no further transitions allowed
TERMINAL_STATES = {
    TaskState.COMPLETED, TaskState.FAILED,
    TaskState.TIMED_OUT, TaskState.CANCELLED,
}

# State transition table: current → allowed next states
VALID_TRANSITIONS: dict[TaskState, set[TaskState]] = {
    TaskState.QUEUED:       {TaskState.DISPATCHED, TaskState.CANCELLED},
    TaskState.DISPATCHED:   {TaskState.ACKNOWLEDGED, TaskState.FAILED, TaskState.TIMED_OUT, TaskState.REROUTE},
    TaskState.ACKNOWLEDGED: {TaskState.RUNNING, TaskState.FAILED, TaskState.TIMED_OUT},
    TaskState.RUNNING:      {TaskState.COMPLETED, TaskState.FAILED, TaskState.TIMED_OUT, TaskState.REROUTE},
    TaskState.REROUTE:      {TaskState.QUEUED, TaskState.FAILED},
    # Terminal states have no outbound transitions
    TaskState.COMPLETED:    set(),
    TaskState.FAILED:       set(),
    TaskState.TIMED_OUT:    set(),
    TaskState.CANCELLED:    set(),
}

# Timeout windows per task priority (seconds)
DISPATCH_TIMEOUT_S: dict[str, int] = {
    "critical": 30,
    "high":     120,
    "medium":   300,
    "low":      600,
}

# Acknowledged → Running timeout (node accepted but hasn't started)
ACK_TO_RUN_TIMEOUT_S: int = 60

# Max re-route attempts before declaring FAILED
MAX_REROUTE_ATTEMPTS: int = 3

# Simulated execution durations for mock runs (seconds — accelerated)
MOCK_EXEC_DURATION_S: dict[str, int] = {
    "critical": 2,
    "high":     3,
    "medium":   4,
    "low":      5,
}

# Default ledger path
DEFAULT_LEDGER_PATH = "pf_task_ledger.jsonl"


# ──────────────────────────────────────────────────────────────────────────────
# § 2  DATA MODELS
# ──────────────────────────────────────────────────────────────────────────────

def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class TaskRecord:
    """
    Full lifecycle record for one task, maintained in the executor's
    in-memory registry and persisted to the JSONL ledger.
    """
    task_id:            str
    instruction_id:     str
    priority:           str
    description:        str
    assigned_node_id:   str
    required_tags:      list[str]   = field(default_factory=list)

    state:              TaskState   = TaskState.QUEUED
    reroute_count:      int         = 0
    composite_score:    float       = 0.0

    queued_at:          str         = ""
    dispatched_at:      str         = ""
    acknowledged_at:    str         = ""
    running_at:         str         = ""
    completed_at:       str         = ""
    failed_at:          str         = ""

    failure_reason:     str         = ""
    execution_result:   dict        = field(default_factory=dict)
    receipts:           list[str]   = field(default_factory=list)  # receipt_ids

    def age_s(self) -> float:
        """Seconds since task was queued."""
        if not self.queued_at:
            return 0.0
        try:
            qt = datetime.fromisoformat(self.queued_at)
            if qt.tzinfo is None:
                qt = qt.replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - qt).total_seconds()
        except ValueError:
            return 0.0

    def dispatch_age_s(self) -> float:
        """Seconds since last dispatch attempt."""
        ref = self.dispatched_at or self.queued_at
        if not ref:
            return 0.0
        try:
            dt = datetime.fromisoformat(ref)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - dt).total_seconds()
        except ValueError:
            return 0.0

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["state"] = self.state.value
        return d


@dataclass
class ExecutionReceipt:
    """
    pf-execution-receipt-v1 — emitted on every state transition.
    Consumed by the Hive Mind dashboard and fed back to Layer 1
    (Health Oracle) as a signal of task completion rates.
    """
    schema:           str  = "pf-execution-receipt-v1"
    receipt_id:       str  = field(default_factory=lambda: str(uuid.uuid4()))
    produced_at:      str  = field(default_factory=_ts)
    executor_version: str  = EXECUTOR_VERSION

    task_id:          str  = ""
    instruction_id:   str  = ""
    assigned_node_id: str  = ""
    priority:         str  = ""

    from_state:       str  = ""
    to_state:         str  = ""
    transition_reason:str  = ""
    elapsed_s:        float= 0.0

    # Populated on COMPLETED
    execution_result: dict = field(default_factory=dict)
    # Populated on FAILED / TIMED_OUT / REROUTE
    failure_detail:   str  = ""
    reroute_signal:   dict = field(default_factory=dict)   # INTEGRATION STUB → Layer 3

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ──────────────────────────────────────────────────────────────────────────────
# § 3  TASK STATE LEDGER
# ──────────────────────────────────────────────────────────────────────────────

class TaskLedger:
    """
    Append-only JSONL ledger.  One line per state transition receipt.
    Compatible with the logging pattern used across all PF modules.

    INTEGRATION STUB — in production, replicate to distributed log store
    (e.g. IPFS dag-json or Post Fiat ledger memo field).
    """

    def __init__(self, path: str = DEFAULT_LEDGER_PATH) -> None:
        self.path = path

    def append_receipt(self, receipt: ExecutionReceipt) -> None:
        with open(self.path, "a") as fh:
            fh.write(json.dumps(receipt.to_dict()) + "\n")

    def append_snapshot(self, record: TaskRecord) -> None:
        """Write full task record snapshot — used on terminal transitions."""
        entry = {"_type": "task_snapshot", **record.to_dict()}
        with open(self.path, "a") as fh:
            fh.write(json.dumps(entry) + "\n")

    def read_all(self) -> list[dict]:
        if not os.path.exists(self.path):
            return []
        entries = []
        with open(self.path) as fh:
            for line in fh:
                line = line.strip()
                if line:
                    try:
                        entries.append(json.loads(line))
                    except json.JSONDecodeError:
                        pass
        return entries


# ──────────────────────────────────────────────────────────────────────────────
# § 4  STATE MACHINE
# ──────────────────────────────────────────────────────────────────────────────

class TaskStateMachine:
    """
    Guards and executes state transitions for a TaskRecord.
    Raises ValueError on illegal transitions.
    """

    @staticmethod
    def transition(
        record:  TaskRecord,
        to:      TaskState,
        reason:  str = "",
    ) -> ExecutionReceipt:
        from_state = record.state
        allowed    = VALID_TRANSITIONS.get(from_state, set())

        if to not in allowed:
            raise ValueError(
                f"Illegal transition {from_state.value} → {to.value} "
                f"for task {record.task_id}. "
                f"Allowed: {[s.value for s in allowed]}"
            )

        now = _ts()
        elapsed = record.dispatch_age_s()

        record.state = to

        if to == TaskState.DISPATCHED:
            record.dispatched_at = now
        elif to == TaskState.ACKNOWLEDGED:
            record.acknowledged_at = now
        elif to == TaskState.RUNNING:
            record.running_at = now
        elif to == TaskState.COMPLETED:
            record.completed_at = now
        elif to in (TaskState.FAILED, TaskState.TIMED_OUT, TaskState.CANCELLED):
            record.failed_at = now
            record.failure_reason = reason

        receipt = ExecutionReceipt(
            task_id          = record.task_id,
            instruction_id   = record.instruction_id,
            assigned_node_id = record.assigned_node_id,
            priority         = record.priority,
            from_state       = from_state.value,
            to_state         = to.value,
            transition_reason= reason,
            elapsed_s        = round(elapsed, 3),
        )
        record.receipts.append(receipt.receipt_id)
        return receipt


# ──────────────────────────────────────────────────────────────────────────────
# § 5  NODE AVAILABILITY REGISTRY
# ──────────────────────────────────────────────────────────────────────────────

class NodeAvailabilityRegistry:
    """
    Tracks active task counts per node.
    In production this would sync with the Health Oracle (Layer 1).
    INTEGRATION STUB — populated from routing instruction metadata here.
    """

    def __init__(self) -> None:
        self._active: dict[str, int] = {}         # node_id → active task count
        self._suppressed: set[str]   = set()

    def register_dispatch(self, node_id: str) -> None:
        self._active[node_id] = self._active.get(node_id, 0) + 1

    def register_completion(self, node_id: str) -> None:
        current = self._active.get(node_id, 0)
        self._active[node_id] = max(0, current - 1)

    def suppress(self, node_id: str) -> None:
        self._suppressed.add(node_id)

    def is_available(self, node_id: str) -> bool:
        return node_id not in self._suppressed

    def active_count(self, node_id: str) -> int:
        return self._active.get(node_id, 0)

    def summary(self) -> dict[str, Any]:
        return {
            "active_tasks_by_node": dict(self._active),
            "suppressed_nodes":     list(self._suppressed),
        }


# ──────────────────────────────────────────────────────────────────────────────
# § 6  DISPATCH ADAPTER  (INTEGRATION STUB layer)
# ──────────────────────────────────────────────────────────────────────────────

class DispatchAdapter:
    """
    All outbound calls to actual nodes live here.
    Every method is an INTEGRATION STUB returning simulated responses.

    In production, replace with:
      • Post Fiat task memo submission (XRPL tx)
      • gRPC call to node agent
      • REST POST to /api/v1/task
    """

    def dispatch(
        self,
        record:  TaskRecord,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """
        INTEGRATION STUB — simulate sending task to assigned node.
        Returns a mock dispatch acknowledgement.
        """
        if dry_run:
            return {"stub": True, "dry_run": True, "node_id": record.assigned_node_id}

        # Simulate 95% ACK rate — 5% nodes fail to acknowledge (network issue)
        import random
        ack = random.random() > 0.05

        return {
            "stub":       True,
            "node_id":    record.assigned_node_id,
            "task_id":    record.task_id,
            "ack":        ack,
            "ack_reason": "accepted" if ack else "node_busy",
            "dispatched_at": _ts(),
        }

    def poll_status(self, record: TaskRecord) -> dict[str, Any]:
        """
        INTEGRATION STUB — poll node for task execution status.
        Simulates realistic state progression based on elapsed time.
        """
        elapsed = record.dispatch_age_s()
        target_duration = MOCK_EXEC_DURATION_S.get(record.priority, 4)

        if record.state == TaskState.DISPATCHED:
            # Simulate ACK arriving within 1s of dispatch
            return {"state": "acknowledged", "progress_pct": 0}

        if record.state == TaskState.ACKNOWLEDGED:
            # Running after brief startup
            if elapsed > 0.5:
                return {"state": "running", "progress_pct": 10}
            return {"state": "acknowledged", "progress_pct": 0}

        if record.state == TaskState.RUNNING:
            progress = min(100, int((elapsed / target_duration) * 100))
            if progress >= 100:
                # Simulate 98% success rate
                import random
                success = random.random() > 0.02
                return {
                    "state":        "completed" if success else "failed",
                    "progress_pct": 100,
                    "result":       {
                        "success":      success,
                        "output_hash":  f"0x{uuid.uuid4().hex[:16]}",
                        "ledger_seq":   9_204_820 + int(elapsed),
                        "gas_used":     random.randint(800, 2400),
                        "tags_resolved":record.required_tags,
                        "stub":         True,  # INTEGRATION STUB
                    } if success else {},
                    "failure":  "" if success else "execution_exception",
                }
            return {"state": "running", "progress_pct": progress}

        return {"state": record.state.value, "progress_pct": 0}

    def cancel(self, record: TaskRecord) -> bool:
        """INTEGRATION STUB — send cancellation signal to node."""
        return True   # assume cancel always succeeds in mock


# ──────────────────────────────────────────────────────────────────────────────
# § 7  HIVE MIND EXECUTOR
# ──────────────────────────────────────────────────────────────────────────────

class HiveMindExecutor:
    """
    Core executor — manages the full lifecycle of all dispatched tasks.

    Public interface:
      ingest_instructions(list[dict])  → intake routing instructions from Layer 3
      tick()                           → advance all in-flight tasks one step
      run_until_settled(timeout_s)     → drive tasks to terminal state (simulate)
      get_summary()                    → dashboard-ready status dict
      export_receipts()                → all pf-execution-receipt-v1 dicts
    """

    def __init__(
        self,
        ledger_path: str = DEFAULT_LEDGER_PATH,
        dry_run:     bool = False,
        verbose:     bool = True,
    ) -> None:
        self._registry:  dict[str, TaskRecord]  = {}   # task_id → TaskRecord
        self._seen_instr: set[str]              = set() # idempotency: instruction_id
        self._receipts:  list[ExecutionReceipt] = []
        self._reroute_signals: list[dict]       = []

        self.node_reg  = NodeAvailabilityRegistry()
        self.adapter   = DispatchAdapter()
        self.sm        = TaskStateMachine()
        self.ledger    = TaskLedger(ledger_path)
        self.dry_run   = dry_run
        self.verbose   = verbose

    # ── public: ingest ────────────────────────────────────────────────────────

    def ingest_instructions(
        self, instructions: list[dict[str, Any]]
    ) -> list[str]:
        """
        Accepts a list of pf-routing-instruction-v1 dicts.
        Returns list of task_ids accepted for execution.
        """
        accepted = []
        for instr in instructions:
            schema = instr.get("schema", "")
            if schema != "pf-routing-instruction-v1":
                self._log(f"[ingest] skip — bad schema '{schema}'")
                continue

            if instr.get("assignment_status") != "assigned":
                status = instr.get("assignment_status")
                self._log(f"[ingest] skip {instr.get('task_id')} — status={status}")
                continue

            instr_id = instr.get("instruction_id", "")
            if instr_id in self._seen_instr:
                self._log(f"[ingest] duplicate instruction_id {instr_id} — idempotent skip")
                continue
            self._seen_instr.add(instr_id)

            task_id = instr.get("task_id", str(uuid.uuid4())[:8])
            if task_id in self._registry:
                self._log(f"[ingest] task {task_id} already registered — skip")
                continue

            record = TaskRecord(
                task_id          = task_id,
                instruction_id   = instr_id,
                priority         = instr.get("task_priority", "medium"),
                description      = instr.get("task_description", ""),
                assigned_node_id = instr.get("assigned_node_id", ""),
                required_tags    = (instr.get("constraint_scores") or {}).get("tags", []),
                composite_score  = instr.get("composite_score", 0.0),
                queued_at        = _ts(),
            )
            self._registry[task_id] = record
            self._log(f"[ingest] queued {task_id} → {record.assigned_node_id} [{record.priority}]")
            accepted.append(task_id)

        return accepted

    # ── public: tick ─────────────────────────────────────────────────────────

    def tick(self) -> list[ExecutionReceipt]:
        """
        Advance every in-flight task by one state-machine step.
        Returns all receipts emitted this tick.
        """
        tick_receipts = []

        for record in list(self._registry.values()):
            if record.state in TERMINAL_STATES:
                continue

            receipts = self._advance(record)
            tick_receipts.extend(receipts)

        self._receipts.extend(tick_receipts)
        return tick_receipts

    # ── public: run until settled ─────────────────────────────────────────────

    def run_until_settled(
        self,
        timeout_s:   float = 30.0,
        tick_interval: float = 0.5,
    ) -> None:
        """
        Drive the event loop until all tasks reach terminal state or timeout.
        Used in --simulate mode.
        """
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            active = [
                r for r in self._registry.values()
                if r.state not in TERMINAL_STATES
            ]
            if not active:
                break
            self.tick()
            time.sleep(tick_interval)

        # Force-timeout anything still in flight
        for record in self._registry.values():
            if record.state not in TERMINAL_STATES:
                self._force_timeout(record)

    # ── public: summary ───────────────────────────────────────────────────────

    def get_summary(self) -> dict[str, Any]:
        """
        Dashboard-ready status.  Fed back to Layer 1 (Health Oracle) as
        execution telemetry — completion rate, failure rate, reroute count.
        INTEGRATION STUB: in production this is published to the State API.
        """
        all_records  = list(self._registry.values())
        total        = len(all_records)
        by_state: dict[str, int] = {}
        for r in all_records:
            by_state[r.state.value] = by_state.get(r.state.value, 0) + 1

        completed = by_state.get("COMPLETED", 0)
        failed    = by_state.get("FAILED", 0) + by_state.get("TIMED_OUT", 0)
        rerouted  = sum(r.reroute_count for r in all_records)

        return {
            "schema":            "pf-executor-summary-v1",
            "produced_at":       _ts(),
            "executor_version":  EXECUTOR_VERSION,
            "task_counts": {
                "total":     total,
                "by_state":  by_state,
                "completed": completed,
                "failed":    failed,
                "in_flight": total - completed - failed - by_state.get("CANCELLED", 0),
            },
            "rates": {
                "completion_pct": round(completed / total * 100, 1) if total else 0,
                "failure_pct":    round(failed    / total * 100, 1) if total else 0,
                "reroute_total":  rerouted,
            },
            "receipts_emitted":  len(self._receipts),
            "reroute_signals":   len(self._reroute_signals),
            "node_registry":     self.node_reg.summary(),
            "stub":              True,  # INTEGRATION STUB
        }

    def export_receipts(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self._receipts]

    def export_task_records(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self._registry.values()]

    # ── private: state advancement ────────────────────────────────────────────

    def _advance(self, record: TaskRecord) -> list[ExecutionReceipt]:
        emitted: list[ExecutionReceipt] = []

        try:
            if record.state == TaskState.QUEUED:
                emitted += self._do_dispatch(record)

            elif record.state == TaskState.DISPATCHED:
                emitted += self._do_check_dispatch(record)

            elif record.state == TaskState.ACKNOWLEDGED:
                emitted += self._do_check_ack(record)

            elif record.state == TaskState.RUNNING:
                emitted += self._do_check_running(record)

            elif record.state == TaskState.REROUTE:
                emitted += self._do_reroute(record)

        except Exception as exc:
            self._log(f"[advance] ERROR on {record.task_id}: {exc}")

        for r in emitted:
            self.ledger.append_receipt(r)
            if record.state in TERMINAL_STATES:
                self.ledger.append_snapshot(record)

        return emitted

    def _do_dispatch(self, record: TaskRecord) -> list[ExecutionReceipt]:
        if not self.node_reg.is_available(record.assigned_node_id):
            self._log(f"[dispatch] {record.task_id} → node {record.assigned_node_id} suppressed")
            receipt = self.sm.transition(record, TaskState.REROUTE, "assigned_node_suppressed")
            record.reroute_count += 1
            return [receipt]

        dispatch_resp = self.adapter.dispatch(record, dry_run=self.dry_run)
        self.node_reg.register_dispatch(record.assigned_node_id)

        receipt = self.sm.transition(
            record, TaskState.DISPATCHED,
            f"dispatched to {record.assigned_node_id} (ack={dispatch_resp.get('ack')})"
        )
        self._log(
            f"[dispatch] {record.task_id} → {record.assigned_node_id} "
            f"[{record.priority}] ack={dispatch_resp.get('ack')}"
        )
        return [receipt]

    def _do_check_dispatch(self, record: TaskRecord) -> list[ExecutionReceipt]:
        timeout = DISPATCH_TIMEOUT_S.get(record.priority, 120)
        if record.dispatch_age_s() > timeout:
            receipt = self.sm.transition(
                record, TaskState.TIMED_OUT,
                f"no_ack_within_{timeout}s"
            )
            self.node_reg.register_completion(record.assigned_node_id)
            self._log(f"[timeout] {record.task_id} — no ACK in {timeout}s")
            return [receipt]

        status = self.adapter.poll_status(record)
        if status.get("state") == "acknowledged":
            receipt = self.sm.transition(record, TaskState.ACKNOWLEDGED, "node_acknowledged")
            self._log(f"[ack] {record.task_id} acknowledged by {record.assigned_node_id}")
            return [receipt]

        return []

    def _do_check_ack(self, record: TaskRecord) -> list[ExecutionReceipt]:
        if record.dispatch_age_s() > ACK_TO_RUN_TIMEOUT_S:
            receipt = self.sm.transition(
                record, TaskState.TIMED_OUT,
                f"ack_to_run_timeout_{ACK_TO_RUN_TIMEOUT_S}s"
            )
            self.node_reg.register_completion(record.assigned_node_id)
            return [receipt]

        status = self.adapter.poll_status(record)
        if status.get("state") == "running":
            receipt = self.sm.transition(record, TaskState.RUNNING, "execution_started")
            self._log(f"[running] {record.task_id} now RUNNING on {record.assigned_node_id}")
            return [receipt]

        return []

    def _do_check_running(self, record: TaskRecord) -> list[ExecutionReceipt]:
        status = self.adapter.poll_status(record)
        node_state = status.get("state")

        if node_state == "completed":
            record.execution_result = status.get("result", {})
            receipt = self.sm.transition(record, TaskState.COMPLETED, "execution_success")
            receipt.execution_result = record.execution_result
            self.node_reg.register_completion(record.assigned_node_id)
            self._log(
                f"[complete] {record.task_id} COMPLETED on {record.assigned_node_id} "
                f"(output_hash={record.execution_result.get('output_hash', 'n/a')})"
            )
            return [receipt]

        if node_state == "failed":
            receipt = self.sm.transition(
                record, TaskState.FAILED,
                status.get("failure", "execution_exception")
            )
            receipt.failure_detail = status.get("failure", "")
            self.node_reg.register_completion(record.assigned_node_id)
            self._log(f"[fail] {record.task_id} FAILED on {record.assigned_node_id}")
            return [receipt]

        running_duration = MOCK_EXEC_DURATION_S.get(record.priority, 4) * 3
        if record.dispatch_age_s() > running_duration:
            receipt = self.sm.transition(
                record, TaskState.TIMED_OUT,
                f"execution_timeout_{running_duration}s"
            )
            self.node_reg.register_completion(record.assigned_node_id)
            return [receipt]

        return []

    def _do_reroute(self, record: TaskRecord) -> list[ExecutionReceipt]:
        if record.reroute_count >= MAX_REROUTE_ATTEMPTS:
            receipt = self.sm.transition(
                record, TaskState.FAILED,
                f"max_reroute_attempts_{MAX_REROUTE_ATTEMPTS}_exhausted"
            )
            self._log(f"[fail] {record.task_id} — reroute limit exhausted")
            return [receipt]

        # Emit reroute signal back to Layer 3
        reroute_signal = {
            "schema":       "pf-reroute-signal-v1",
            "signal_id":    str(uuid.uuid4()),
            "task_id":      record.task_id,
            "priority":     record.priority,
            "description":  record.description,
            "required_tags":record.required_tags,
            "exclude_node": record.assigned_node_id,   # avoid same node
            "reroute_count":record.reroute_count,
            "reason":       record.failure_reason,
            "emitted_at":   _ts(),
            "stub":         True,  # INTEGRATION STUB → Layer 3 re-intake
        }
        self._reroute_signals.append(reroute_signal)

        # Re-queue — same task_id, new attempt
        receipt = self.sm.transition(record, TaskState.QUEUED, "reroute_requeued")
        receipt.reroute_signal = reroute_signal
        self._log(
            f"[reroute] {record.task_id} requeued (attempt {record.reroute_count}) "
            f"excluding {record.assigned_node_id}"
        )
        return [receipt]

    def _force_timeout(self, record: TaskRecord) -> None:
        if record.state not in TERMINAL_STATES:
            try:
                self.sm.transition(record, TaskState.TIMED_OUT, "executor_timeout_forced")
            except ValueError:
                pass

    def _log(self, msg: str) -> None:
        if self.verbose:
            print(f"  {_ts()[:19]}  {msg}")


# ──────────────────────────────────────────────────────────────────────────────
# § 8  REPORT PRINTER
# ──────────────────────────────────────────────────────────────────────────────

def print_execution_report(
    executor: HiveMindExecutor,
    scenario: str = "simulation",
) -> None:
    summary = executor.get_summary()
    records = executor.export_task_records()
    receipts = executor.export_receipts()

    state_icons = {
        "COMPLETED":    "✓",
        "FAILED":       "✗",
        "TIMED_OUT":    "⏱",
        "CANCELLED":    "⊘",
        "REROUTE":      "↺",
        "RUNNING":      "▶",
        "DISPATCHED":   "→",
        "ACKNOWLEDGED": "◉",
        "QUEUED":       "○",
    }

    print("\n╔══════════════════════════════════════════════════════════════════╗")
    print("║     POST FIAT HIVE MIND EXECUTOR  —  EXECUTION REPORT           ║")
    print("╚══════════════════════════════════════════════════════════════════╝")
    print(f"  Scenario     : {scenario.upper()}")
    print(f"  Produced at  : {summary['produced_at']}")
    tc = summary["task_counts"]
    rt = summary["rates"]
    print(f"  Tasks total  : {tc['total']}  |  "
          f"Completed: {tc['completed']}  |  "
          f"Failed: {tc['failed']}  |  "
          f"In-flight: {tc['in_flight']}")
    print(f"  Completion   : {rt['completion_pct']}%  |  "
          f"Failure: {rt['failure_pct']}%  |  "
          f"Reroutes: {rt['reroute_total']}")
    print(f"  Receipts     : {summary['receipts_emitted']}")
    print()

    # Node load table
    node_tasks = summary["node_registry"]["active_tasks_by_node"]
    if node_tasks:
        print("── NODE LOAD POST-EXECUTION ──────────────────────────────────────")
        for node_id, cnt in sorted(node_tasks.items()):
            bar = "█" * cnt if cnt else "—"
            print(f"  {node_id:<28}  {bar}  ({cnt} active)")
        print()

    # Task summary table
    print("── TASK EXECUTION SUMMARY ────────────────────────────────────────")
    print(f"  {'TASK ID':<14} {'PRI':<10} {'STATE':<14} {'NODE':<26} {'TRANSITIONS'}")
    for rec in sorted(records, key=lambda r: (r["priority"], r["task_id"])):
        icon  = state_icons.get(rec["state"], "?")
        trans = len(rec.get("receipts", []))
        node  = rec.get("assigned_node_id", "—")[:24]
        print(f"  {icon} {rec['task_id']:<13} {rec['priority']:<10} "
              f"{rec['state']:<14} {node:<26} {trans} receipts")
    print()

    # Transition timeline
    print("── TRANSITION TIMELINE ───────────────────────────────────────────")
    for r in receipts:
        icon = state_icons.get(r["to_state"], "?")
        print(f"  {r['produced_at'][11:19]}  {icon}  "
              f"{r['task_id']:<14}  "
              f"{r['from_state']:>12} → {r['to_state']:<14}  "
              f"{r['transition_reason'][:42]}")

    # Reroute signals
    if executor._reroute_signals:
        print()
        print("── REROUTE SIGNALS → LAYER 3 ─────────────────────────────────────")
        for sig in executor._reroute_signals:
            print(f"  ↺ {sig['task_id']}  exclude={sig['exclude_node']}  "
                  f"reason={sig['reason']}  attempt={sig['reroute_count']}")

    print()
    print("── INTEGRATION CHAIN STATUS ──────────────────────────────────────")
    print("  Layer 1  pf_network_health_oracle.py    ✓ feeds network status")
    print("  Layer 2  pf_context_injector.py         ✓ formats global state")
    print("  Layer 3  pf_task_routing_engine.py      ✓ assigns node per task")
    print("  Layer 4  pf_signal_arbiter.py           ✓ resolves agent conflicts")
    print("  Layer 5  pf_hive_mind_executor.py       ✓ dispatches + tracks lifecycle")
    print("  Feedback pf-execution-receipt-v1        → Layer 1 completion signal")
    print("           pf-reroute-signal-v1           → Layer 3 re-intake (stalls)")
    print("  INTEGRATION STUB: live node RPC not yet active")
    print("═" * 68)


# ──────────────────────────────────────────────────────────────────────────────
# § 9  MOCK FULL-STACK RUNNER
# ──────────────────────────────────────────────────────────────────────────────

def run_full_stack_simulation(
    scenario:    str  = "mixed",
    ledger_path: str  = DEFAULT_LEDGER_PATH,
    verbose:     bool = True,
) -> dict[str, Any]:
    """
    Drives the complete 5-layer stack end-to-end using mock data.

    Layer 3 (Routing Engine) produces routing instructions.
    Layer 5 (this module) executes them through the state machine.
    Returns the executor summary dict.
    """
    # Import Layer 3 inline to keep this module independently runnable
    try:
        from pf_task_routing_engine import (
            generate_mock_context_payload,
            run_routing_pipeline,
        )
    except ImportError:
        print("[executor] WARNING: pf_task_routing_engine not found. "
              "Using stub instructions.", file=sys.stderr)
        return _run_stub_simulation(scenario, ledger_path, verbose)

    if verbose:
        print(f"\n[stack] Generating context payload — scenario={scenario}")
    payload      = generate_mock_context_payload(scenario)
    instructions = run_routing_pipeline(payload, verbose=False)

    if verbose:
        assigned = [i for i in instructions if i.get("assignment_status") == "assigned"]
        print(f"[stack] Layer 3 produced {len(instructions)} instructions, "
              f"{len(assigned)} assigned")

    executor = HiveMindExecutor(
        ledger_path=ledger_path,
        verbose=verbose,
    )
    accepted = executor.ingest_instructions(instructions)

    if verbose:
        print(f"[stack] Executor ingested {len(accepted)} tasks — running simulation")

    executor.run_until_settled(timeout_s=60.0, tick_interval=0.3)

    if verbose:
        print_execution_report(executor, scenario=scenario)

    return {
        "summary":       executor.get_summary(),
        "instructions":  instructions,
        "receipts":      executor.export_receipts(),
        "task_records":  executor.export_task_records(),
    }


def _run_stub_simulation(
    scenario: str, ledger_path: str, verbose: bool
) -> dict[str, Any]:
    """Fallback if pf_task_routing_engine is not available."""
    stub_instructions = [
        {
            "schema":           "pf-routing-instruction-v1",
            "instruction_id":   str(uuid.uuid4()),
            "task_id":          f"stub-task-{i:03d}",
            "task_priority":    p,
            "task_description": f"Stub {p} task {i}",
            "assigned_node_id": f"stub-node-{(i % 3) + 1:02d}",
            "assignment_status":"assigned",
            "composite_score":  0.75,
            "constraint_scores":{"stake_weight":0.8,"uptime":0.9,"specialization":0.7,"load_headroom":0.6},
        }
        for i, p in enumerate(["critical","high","medium","medium","low"])
    ]
    executor = HiveMindExecutor(ledger_path=ledger_path, verbose=verbose)
    executor.ingest_instructions(stub_instructions)
    executor.run_until_settled(timeout_s=30.0, tick_interval=0.3)
    if verbose:
        print_execution_report(executor, scenario=f"{scenario}-stub")
    return {"summary": executor.get_summary(), "receipts": executor.export_receipts()}


# ──────────────────────────────────────────────────────────────────────────────
# § 10  HELPERS  (see also _ts defined above § 2)
# ──────────────────────────────────────────────────────────────────────────────


# ──────────────────────────────────────────────────────────────────────────────
# § 11  CLI
# ──────────────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pf_hive_mind_executor",
        description="Post Fiat Hive Mind Task Executor — Layer 5"
    )
    parser.add_argument(
        "--scenario",
        choices=["mixed", "degraded", "fork"],
        default="mixed",
        help="Mock scenario passed to Layer 3 (default: mixed)",
    )
    parser.add_argument(
        "--ledger", default=DEFAULT_LEDGER_PATH,
        help=f"JSONL ledger output path (default: {DEFAULT_LEDGER_PATH})",
    )
    parser.add_argument(
        "--json-only", action="store_true",
        help="Output raw JSON summary only",
    )
    parser.add_argument(
        "--quiet", action="store_true",
        help="Suppress per-tick log lines",
    )
    args = parser.parse_args()

    result = run_full_stack_simulation(
        scenario    = args.scenario,
        ledger_path = args.ledger,
        verbose     = not args.quiet and not args.json_only,
    )
    if args.json_only:
        print(json.dumps(result["summary"], indent=2))


if __name__ == "__main__":
    main()
