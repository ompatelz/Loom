"""Command-line client for the Loom API, plus a trusted-local server launcher."""

import argparse
import json
import os
import sys

import httpx


def main(argv: list[str] | None = None, client: httpx.Client | None = None) -> int:
    parser = argparse.ArgumentParser(prog="loom")
    parser.add_argument(
        "--url", default=os.environ.get("LOOM_URL", "http://127.0.0.1:8000")
    )
    commands = parser.add_subparsers(dest="command", required=True)

    serve = commands.add_parser("serve", help="run the API against PostgreSQL")
    serve.add_argument("--dsn", default=os.environ.get("LOOM_DSN"))
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)

    worker = commands.add_parser("worker", help="run the demo worker")
    worker.add_argument("--dsn", default=os.environ.get("LOOM_DSN"))
    worker.add_argument("--queue", default="default")
    worker.add_argument(
        "--max-seconds", type=float, default=600, help="exit after this long"
    )

    start = commands.add_parser("start")
    start.add_argument("workflow_id")
    start.add_argument("workflow_type", nargs="?", default="approval_demo")
    start.add_argument("--queue", default="default")
    start.add_argument("--input", default="null", help="JSON input")
    for name in ("describe", "history", "approve"):
        sub = commands.add_parser(name)
        sub.add_argument("run_id")
    approve = commands.choices["approve"]
    approve.add_argument("signal_id")
    approve.add_argument("--payload", default="null", help="JSON payload")
    args = parser.parse_args(argv)

    if args.command == "serve":
        if not args.dsn:
            parser.error("Set --dsn or LOOM_DSN")
        import uvicorn

        from loom.api import LOCAL_HOSTS, create_app
        from loom.store import Store

        store = Store(args.dsn)
        store.migrate()
        local = args.host in ("127.0.0.1", "localhost", "::1")
        if not local:
            print(
                f"warning: {args.host} is reachable from other machines and Loom has no authentication",
                file=sys.stderr,
            )
        # Off loopback, the Host check cannot know the public names, so it is disabled.
        app = create_app(store, allowed_hosts=LOCAL_HOSTS if local else None)
        uvicorn.run(app, host=args.host, port=args.port)
        return 0

    if args.command == "worker":
        if not args.dsn:
            parser.error("Set --dsn or LOOM_DSN")
        from loom.local_worker import run_worker
        from loom.store import Store

        store = Store(args.dsn)
        store.migrate()
        try:
            done = run_worker(store, args.queue, max_seconds=args.max_seconds)
        except KeyboardInterrupt:
            return 130
        print(json.dumps({"tasks_run": done}))
        return 0

    try:
        match args.command:
            case "start":
                request = (
                    "POST",
                    "/runs",
                    {
                        "workflow_id": args.workflow_id,
                        "workflow_type": args.workflow_type,
                        "queue": args.queue,
                        "input": json.loads(args.input),
                    },
                )
            case "describe":
                request = ("GET", f"/runs/{args.run_id}", None)
            case "history":
                request = ("GET", f"/runs/{args.run_id}/history", None)
            case _:
                request = (
                    "POST",
                    f"/runs/{args.run_id}/signals/approval",
                    {"signal_id": args.signal_id, "payload": json.loads(args.payload)},
                )
    except json.JSONDecodeError as error:
        parser.error(f"Invalid JSON: {error}")

    method, path, body = request
    owned = client is None
    http = client or httpx.Client(base_url=args.url)
    try:
        response = http.request(method, path, json=body)
    except httpx.HTTPError as error:
        print(json.dumps({"error": str(error)}), file=sys.stderr)
        return 2
    finally:
        if owned:
            http.close()
    try:
        data = response.json()
    except ValueError:
        data = {"error": f"HTTP {response.status_code}", "body": response.text[:500]}
    stream = sys.stdout if response.is_success else sys.stderr
    print(json.dumps(data, sort_keys=True), file=stream)
    return 0 if response.is_success else 1


if __name__ == "__main__":
    raise SystemExit(main())
