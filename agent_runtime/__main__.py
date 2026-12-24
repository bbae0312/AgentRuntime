import argparse
import json
import os
import sys

from .demo import DEMO
from .journal import JournalError
from .runtime import Runtime, RunBusyError, StepExecutionError


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local durable agent workflow runtime")
    parser.add_argument("--db", default="out/agent-runtime.sqlite3")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="Start or resume the offline example")
    demo.add_argument("--run-id", default="demo")
    demo.add_argument("--task", default="Investigate a failing health check")
    faults = demo.add_mutually_exclusive_group()
    ids = [step.id for step in DEMO.steps]
    faults.add_argument("--crash-before", choices=ids, help="Exit before a result is committed")
    faults.add_argument("--crash-after", choices=ids, help="Exit after a result is committed")
    for command in ("inspect", "events"):
        item = sub.add_parser(command)
        item.add_argument("--run-id", default="demo")
    args = parser.parse_args(argv)
    runtime = Runtime(args.db)

    def inject(phase, context):
        crash = (phase == "before_commit" and context.step_id == args.crash_before
                 or phase == "after_commit" and context.step_id == args.crash_after)
        if crash:
            print(f"Simulated process crash: {phase} {context.step_id}", flush=True)
            os._exit(75)

    try:
        if args.command == "demo":
            result = runtime.run(DEMO, args.run_id, {"task": args.task}, inject)
        elif args.command == "inspect":
            result = runtime.inspect(args.run_id)
        else:
            result = runtime.events(args.run_id)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (JournalError, RunBusyError, StepExecutionError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
