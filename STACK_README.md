# Post Fiat Protocol — Off-Chain Coordination Stack

**Status: Layer 1–5 complete. All INTEGRATION STUB markers indicate live RPC/UNL connection points pending testnet activation.**

## Architecture

```
pf_network_health_oracle.py      Layer 1 — UNL telemetry → pf-network-health-v1
         │
         ▼
pf_context_injector.py           Layer 2 — global state signals → pf-context-payload-v1
         │
         ▼
pf_task_routing_engine.py        Layer 3 — deterministic node assignment → pf-routing-instruction-v1
         │
         ▼
pf_signal_arbiter.py             Layer 4 — multi-agent conflict resolution → pf-consensus-action-v1
         │
         ▼
pf_hive_mind_executor.py         Layer 5 — task lifecycle + dispatch → pf-execution-receipt-v1
         │
         ▼ (feedback loop)
Layer 1  ← pf-execution-receipt-v1  (completion telemetry)
Layer 3  ← pf-reroute-signal-v1    (stalled task re-routing)
```

## Test Coverage

| Module | Assertions | Test Groups |
|---|---|---|
| Layer 1 — Health Oracle | 58 | 12 |
| Layer 3 — Routing Engine | 58 | 12 |
| Layer 4 — Signal Arbiter | 33 | 10 |
| Layer 5 — Executor | 56 | 11 |
| **Total** | **205** | **45** |

Run all:
```bash
python test_pf_network_health_oracle.py
python test_pf_task_routing_engine.py
python test_pf_signal_arbiter.py
python test_pf_hive_mind_executor.py
```

## Run the full 5-layer stack

```bash
# Full pipeline simulation — Layer 1 context → Layer 5 execution
python pf_hive_mind_executor.py --scenario mixed

# Network under stress — medium/low tasks gated
python pf_hive_mind_executor.py --scenario degraded

# Ledger fork — only critical tasks pass all the way through
python pf_hive_mind_executor.py --scenario fork

# Write execution ledger to JSONL
python pf_hive_mind_executor.py --scenario mixed --ledger audit.jsonl
```

## Layer 5 — Task State Machine

```
QUEUED → DISPATCHED → ACKNOWLEDGED → RUNNING → COMPLETED
                   ↘ TIMED_OUT          ↘ FAILED
                   ↘ REROUTE ──────────→ QUEUED (≤3 attempts)
                                       ↘ FAILED (attempts exhausted)
```

## Design constraints

- Pure stdlib — zero third-party dependencies
- INTEGRATION STUB on all live I/O (UNL, node RPC, IPFS, WebSocket)
- Append-only JSONL logging across all layers
- --simulate / --daemon / --watch modes on every module
- Idempotent: duplicate instruction_id is a no-op; terminal states reject transitions

## Schema lineage

```
pf-peer-health-v1           → Layer 1
pf-network-health-v1        Layer 1 → Layer 2
pf-context-payload-v1       Layer 2 → Layer 3
pf-routing-instruction-v1   Layer 3 → Layer 5
pf-signal-v1                agents  → Layer 4
pf-consensus-action-v1      Layer 4 → Hive Mind
pf-execution-receipt-v1     Layer 5 → Layer 1 (feedback)
pf-reroute-signal-v1        Layer 5 → Layer 3 (stall re-routing)
```
