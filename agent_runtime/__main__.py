import argparse
import json
import os
import sys

from .demo import DEMO, make_dag_demo
from .journal import JournalError
from .model import RunCancelledError
from .runtime import Runtime, RunBusyError, StepExecutionError
from .tools import OllamaClient
from .stats import summarize_run
from .profile import profile_run


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local durable agent workflow runtime")
    parser.add_argument("--db", default="out/agent-runtime.sqlite3")
    sub = parser.add_subparsers(dest="command", required=True)

    def demo_options(command, default_id, workflow):
        item = sub.add_parser(command, help="Start or resume the example workflow")
        item.add_argument("--run-id", default=default_id)
        item.add_argument("--task", default="Investigate a failing health check")
        faults = item.add_mutually_exclusive_group()
        ids = [step.id for step in workflow.steps]
        faults.add_argument("--crash-before", choices=ids, help="Exit before a result is committed")
        faults.add_argument("--crash-after", choices=ids, help="Exit after a result is committed")
        return item

    demo_options("demo", "demo", DEMO)
    dag = demo_options("dag-demo", "dag-demo", make_dag_demo())
    dag.add_argument("--workers", type=int, default=4)
    dag.add_argument("--ollama-model", help="Opt in to real Ollama planner and summary calls")
    dag.add_argument("--ollama-url", default="http://127.0.0.1:11434")

    for command in ("inspect", "events", "cancel", "stats", "profile"):
        item = sub.add_parser(command)
        item.add_argument("--run-id", default="demo")
    args = parser.parse_args(argv)

    def inject(phase, context):
        crash = (phase == "before_commit" and context.step_id == args.crash_before
                 or phase == "after_commit" and context.step_id == args.crash_after)
        if crash:
            print(f"Simulated process crash: {phase} {context.step_id}", flush=True)
            os._exit(75)

    try:
        runtime = Runtime(args.db, max_workers=getattr(args, "workers", 1))
        if args.command == "demo":
            result = runtime.run(DEMO, args.run_id, {"task": args.task}, inject)
        elif args.command == "dag-demo":
            client = OllamaClient(args.ollama_model, args.ollama_url) if args.ollama_model else None
            result = runtime.run(make_dag_demo(client), args.run_id, {
                "task": args.task, "model": args.ollama_model,
                "ollama_url": args.ollama_url if client is not None else None,
            }, inject)
        elif args.command == "inspect":
            result = runtime.inspect(args.run_id)
        elif args.command == "profile":
            result = profile_run(args.run_id, runtime.events(args.run_id))
        elif args.command == "stats":
            result = summarize_run(runtime.inspect(args.run_id))
        elif args.command == "cancel":
            result = runtime.cancel(args.run_id)
        else:
            result = runtime.events(args.run_id)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except RunCancelledError as exc:
        print(str(exc), file=sys.stderr)
        return 3
    except (JournalError, RunBusyError, StepExecutionError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
