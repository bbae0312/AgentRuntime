"""An offline agent-shaped workflow: plan, tool call, and summarize."""

from .model import Step, Workflow


DOCUMENTS = {
    "health": "Check the service health endpoint and recent deployment logs.",
    "latency": "Compare p95 latency before and after deployment and inspect the queue.",
    "default": "Collect an error message, reproduction steps and affected component.",
}


def plan(context):
    task = context.input["task"].lower()
    topic = next((key for key in ("health", "latency") if key in task), "default")
    # Offline stand-in for a planner model. The runtime stores this response.
    return {"tool": "lookup", "topic": topic}


def lookup(context):
    topic = context.results["plan"]["topic"]
    return {"topic": topic, "finding": DOCUMENTS[topic]}


def summarize(context):
    finding = context.results["lookup"]["finding"]
    return {"task": context.input["task"], "recommendation": finding}


DEMO = Workflow("support-agent", "1", (
    Step("plan", plan),
    Step("lookup", lookup),
    Step("summarize", summarize),
))


# Clearly synthetic incident data used by the offline demonstration.
SIGNALS = {
    "health": {"failed_health_checks": 3, "recent_deploy": True},
    "latency": {"p95_ms": 240, "previous_p95_ms": 100, "queue_depth": 12},
    "default": {"reproduction_available": False},
}


def diagnostics(context):
    topic = context.results["plan"]["topic"]
    return {"topic": topic, "simulated_signals": SIGNALS[topic]}


def make_dag_demo(client=None):
    """An explicit fan-out/fan-in workflow with optional real model calls."""
    import json
    from .model import RetryPolicy

    def model_plan(context):
        response = client.chat(context, [
            {"role": "system", "content": 'Classify the incident. Return JSON with a single "topic" key: health, latency, or default.'},
            {"role": "user", "content": context.input["task"]},
        ], json_mode=True)
        value = json.loads(response)
        if not isinstance(value, dict) or value.get("topic") not in tuple(DOCUMENTS):
            raise ValueError("Planner returned an unsupported topic")
        return {"tool": "lookup", "topic": value["topic"]}

    def model_summary(context):
        if client is None:
            return {"task": context.input["task"],
                    "recommendation": context.results["lookup"]["finding"],
                    "diagnostics": context.results["diagnostics"]}
        response = client.chat(context, [
            {"role": "system", "content": "Summarize the incident and recommend the next diagnostic step. The provided signals are synthetic, not live production observations."},
            {"role": "user", "content": json.dumps({
                "task": context.input["task"], "tool_results": context.results,
            }, ensure_ascii=False)},
        ])
        return {"task": context.input["task"], "recommendation": response,
                "diagnostics": context.results["diagnostics"]}

    policy = RetryPolicy(max_attempts=3, initial_delay=0.2) if client is not None else None
    deadline = 30.0 if client is not None else None
    return Workflow("support-agent-dag", "1", (
        Step("plan", model_plan if client is not None else plan, (), policy, deadline),
        Step("lookup", lookup, ("plan",)),
        Step("diagnostics", diagnostics, ("plan",)),
        Step("summarize", model_summary, ("lookup", "diagnostics"), policy, deadline),
    ))
