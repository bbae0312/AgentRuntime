"""Read-only timing analysis of a persisted workflow journal."""

from datetime import datetime, timedelta

from .journal import replay


def _ms(duration):
    return round(duration.total_seconds() * 1000, 3)


def _critical_path(workflow, order, durations):
    """Longest dependency chain weighted by observed attempt durations."""
    ids = workflow["steps"]
    deps = workflow.get("dependencies")
    if deps is None:  # Original sequential workflow format.
        deps = {sid: [ids[i - 1]] if i else [] for i, sid in enumerate(ids)}

    # The journal commits prerequisites before starting a dependent, so
    # completion order is topological even for out-of-order definitions.
    costs, parents = {}, {}
    internal = set()
    for sid in order:
        internal.update(deps[sid])
        parent = max(deps[sid], key=costs.get, default=None)
        parents[sid] = parent
        costs[sid] = durations[sid] + costs.get(parent, timedelta())

    # Break ties by definition order and retain zero-duration terminal steps.
    end = max((sid for sid in ids if sid not in internal), key=costs.get)
    path = []
    current = end
    while current is not None:
        path.append(current)
        current = parents[current]
    return {"steps": path[::-1], "duration_ms": _ms(costs[end])}


def profile_run(run_id, events):
    """Pair starts and finishes by attempt, excluding retry and restart gaps."""
    snapshot = replay(run_id, events)
    workflow = snapshot["workflow"]
    durations = {sid: timedelta() for sid in workflow["steps"]}
    starts, order = {}, []
    invalid = 0
    for event in events:
        kind = event["kind"]
        if kind not in ("STEP_STARTED", "STEP_COMPLETED", "STEP_FAILED"):
            continue
        sid = event["step_id"]
        key = (sid, event["attempt"])
        timestamp = datetime.fromisoformat(event["occurred_at"])
        if kind == "STEP_STARTED":
            starts[key] = timestamp
            continue
        start = starts.pop(key, None)
        if start is None or timestamp < start:
            invalid += 1
        else:
            durations[sid] += timestamp - start
        if kind == "STEP_COMPLETED":
            order.append(sid)

    unmeasured = invalid + len(starts)
    path = None
    if snapshot["status"] == "COMPLETED" and not unmeasured:
        path = _critical_path(workflow, order, durations)
    return {
        "run_id": run_id,
        "status": snapshot["status"],
        "step_ms": {sid: _ms(value) for sid, value in durations.items()},
        "total_work_ms": _ms(sum(durations.values(), timedelta())),
        "unmeasured_attempts": unmeasured,
        "critical_path": path,
    }
