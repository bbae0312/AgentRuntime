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
