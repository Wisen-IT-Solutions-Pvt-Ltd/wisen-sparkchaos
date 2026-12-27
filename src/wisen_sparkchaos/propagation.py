"""Failure propagation graph, built from recorded links only.

Every edge states its basis: ``instrumented`` (this package caused or saw it directly) or ``spark`` (Spark's own
job-to-stage structure). Events are never linked just because they happened close together.
"""

from __future__ import annotations

from typing import Any

from .results import ExperimentResult


def build_graph(result: ExperimentResult) -> Any:
    import networkx as nx

    g = nx.DiGraph()

    def edge(a: str, b: str, relation: str, basis: str) -> None:
        g.add_edge(a, b, relation=relation, basis=basis)

    fault_run = next((r for r in result.runs if r.role == "fault"), None)
    if fault_run is None:
        return g
    run = "run:fault"
    g.add_node(run, kind="run", status="completed" if fault_run.completed else "failed")
    touched: set[int] = set()
    for e in result.events:
        if e["kind"] == "recovered":
            node = _node(e)
            if node in g:
                g.nodes[node]["status"] = "recovered"
            continue
        if e["kind"] != "activated":
            continue
        fault, node = f"fault:{e['fault_id']}", _node(e)
        g.add_node(fault, kind="fault", status="injected")
        g.add_node(node, kind=node.split(":")[0], status="affected")
        edge(fault, node, "injected into", "instrumented")
        stage = e.get("stage", -1)
        if isinstance(stage, int) and stage >= 0:
            touched.add(stage)
            edge(node, f"stage:{stage}", "failed attempt in", "instrumented")
        elif not fault_run.completed and fault_run.error_injected:
            edge(node, run, "error reached the driver program", "instrumented")
    for job in fault_run.jobs:
        jid = f"job:{job['job']}"
        g.add_node(jid, kind="job", status=job["status"].lower())
        edge(jid, run, "part of", "spark")
        for s in job["stages"]:
            sid = f"stage:{s['stage']}"
            hit = s["stage"] in touched or s["failed_tasks"] > 0 or s["attempts"] > 1
            g.add_node(sid, kind="stage", status="affected" if hit else "unaffected", failed_tasks=s["failed_tasks"])
            edge(sid, jid, "part of", "spark")
    for i, r in enumerate(x for x in result.runs if x.role == "recovery"):
        node = f"run:recovery-{i}"
        g.add_node(node, kind="run", status="completed" if r.completed else "failed")
        edge(run if i == 0 else f"run:recovery-{i - 1}", node, "restarted as", "instrumented")
    if result.consistency is not None:
        same = result.consistency.equivalent
        g.add_node("output", kind="output", status={True: "equivalent", False: "different", None: "unknown"}[same])
        last = [n for n in g if n.startswith("run:")][-1]
        edge(last, "output", "produced", "instrumented")
    for n in g:
        g.nodes[n].setdefault("kind", n.split(":")[0])
        g.nodes[n].setdefault("status", "affected")
    return g


def _node(e: dict[str, Any]) -> str:
    return f"task:{e['target']}/partition-{e['partition']}" if "partition" in e else str(e["target"])


def graph_dict(result: ExperimentResult) -> dict[str, Any]:
    g = build_graph(result)
    return {
        "nodes": [{"id": n, **d} for n, d in g.nodes(data=True)],
        "edges": [{"from": a, "to": b, **d} for a, b, d in g.edges(data=True)],
    }
