"""Execution statistics derived from a persisted run snapshot."""

from collections import Counter


def summarize_run(snapshot):
    steps = list(snapshot["steps"].values())
    counts = Counter(step["status"] for step in steps)
    total = len(steps)
    completed = counts["COMPLETED"]

    return {
        "run_id": snapshot["run_id"],
        "status": snapshot["status"],
        "total_steps": total,
        "completed_steps": completed,
        "pending_steps": counts["PENDING"],
        "running_steps": counts["RUNNING"],
        "failed_steps": counts["FAILED"],
        "total_attempts": sum(s["attempt"] for s in steps),
        "repeated_attempts": sum(
            max(0, s["attempt"] - 1) for s in steps
        ),
        "completion_rate_pct": (
            round(completed / total * 100, 2)
            if total else 0.0
        ),
    }
