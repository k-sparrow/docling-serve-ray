# -------------------------------------
# Copyright (c) 2026, Dror Kabely
# -------------------------------------
#
"""The repo's Compose projects on the dev box, in dependency order.

    bazel run //:stack -- up [--load] [PROJECT...]       # and what they depend on
    bazel run //:stack -- down [-v] [--all] [PROJECT...]
    bazel run //:stack -- ps [PROJECT...]
    bazel run //:stack -- logs PROJECT [docker compose logs args...]

No PROJECT means all of them. Compose can't order separate projects (there is
no `depends_on` across them), so `up` does: infra, then parsing, then
orchestration; ingestion needs only infra. It waits for each project to be
ready before starting the next: every container healthy, or running when it
has no healthcheck, and every one-shot (s3-init, pg-init, ...) exited 0.

`down` stops only the projects named, in reverse order; `--all` stops what
they depend on as well. Stopping a project another one depends on leaves the
shared network in place until that one stops too (Compose warns).

Runs in the source tree, against the default project and network names, so
it is the same stack the READMEs describe. Host-port overrides
(S3_HOST_PORT, NGINX_HOST_PORT, ...) pass through from the environment.
"""

import argparse
import json
import os
import subprocess
import sys
import time

# Project -> (compose file, the projects it needs running first).
PROJECTS = {
    "infra": ("infra/docker-compose.yml", []),
    "parsing": ("parsing/docker-compose.yml", ["infra"]),
    "orchestration": ("orchestration/docker-compose.yml", ["parsing"]),
    "ingestion": ("ingestion/docpipe/docker-compose.yml", ["infra"]),
}
ORDER = ["infra", "parsing", "orchestration", "ingestion"]

# What `up --load` builds and loads into Docker, per project.
IMAGES = {
    "infra": [],
    "parsing": [
        "//parsing/src/patches/docling_serve:tarball",
        "//parsing/src/facade:tarball",
        "//parsing/src/nginx:tarball",
    ],
    "orchestration": [
        "//orchestration/src/orchestration:tarball",
        "//orchestration/src/callback_relay:tarball",
    ],
    "ingestion": ["//ingestion/docpipe/src/image:tarball"],
}

READY_TIMEOUT_S = 900


def closure(projects: list[str]) -> list[str]:
    """`projects` and everything they depend on, in start order."""
    needed: set[str] = set()
    todo = list(projects)
    while todo:
        project = todo.pop()
        if project not in needed:
            needed.add(project)
            todo.extend(PROJECTS[project][1])
    return [p for p in ORDER if p in needed]


def compose(
    project: str, *args: str, check: bool = True
) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", project, "-f", PROJECTS[project][0], *args]
    return subprocess.run(cmd, check=check)


def containers(project: str) -> list[dict]:
    out = subprocess.run(
        ["docker", "compose", "-p", project, "ps", "--all", "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if not out:
        return []
    # One JSON object per line (current Compose) or one array (older).
    if out.startswith("["):
        return json.loads(out)
    return [json.loads(line) for line in out.splitlines()]


def wait_ready(project: str) -> None:
    deadline = time.monotonic() + READY_TIMEOUT_S
    waiting: list[str] = []
    while time.monotonic() < deadline:
        waiting = []
        for c in containers(project):
            state, health = c.get("State"), c.get("Health", "")
            if state == "exited":
                if c.get("ExitCode") != 0:
                    compose(project, "logs", "--tail", "30", c["Service"], check=False)
                    sys.exit(f"{project}: {c['Service']} exited {c.get('ExitCode')}")
            elif not (state == "running" and health in ("", "healthy")):
                waiting.append(f"{c['Service']} ({health or state})")
        if not waiting:
            print(f"{project}: ready")
            return
        time.sleep(3)
    sys.exit(f"{project}: not ready after {READY_TIMEOUT_S}s: {', '.join(waiting)}")


def up(projects: list[str], load: bool) -> None:
    order = closure(projects)
    if load:
        for project in order:
            for target in IMAGES[project]:
                subprocess.run(["bazel", "run", target], check=True)
    for project in order:
        print(f"== {project}: up")
        compose(project, "up", "-d")
        wait_ready(project)


def down(projects: list[str], volumes: bool, dependencies: bool) -> None:
    order = closure(projects) if dependencies else [p for p in ORDER if p in projects]
    for project in reversed(order):
        print(f"== {project}: down")
        compose(project, "down", *(["--volumes"] if volumes else []))


def main() -> None:
    # Our lines interleave with docker compose's own output.
    sys.stdout.reconfigure(line_buffering=True)
    workspace = os.environ.get("BUILD_WORKSPACE_DIRECTORY")
    if not workspace:
        sys.exit("run me with `bazel run //:stack -- ...`")
    os.chdir(workspace)

    parser = argparse.ArgumentParser(prog="bazel run //:stack --")
    sub = parser.add_subparsers(dest="command", required=True)
    p_up = sub.add_parser("up", help="start projects and what they depend on")
    p_up.add_argument(
        "--load", action="store_true", help="build and load their images first"
    )
    p_down = sub.add_parser("down", help="stop projects")
    p_down.add_argument(
        "-v", "--volumes", action="store_true", help="also remove their volumes"
    )
    p_down.add_argument(
        "--all", action="store_true", help="also stop what they depend on"
    )
    p_ps = sub.add_parser("ps", help="status of projects")
    for p in (p_up, p_down, p_ps):
        p.add_argument("projects", nargs="*", metavar="PROJECT", help=", ".join(ORDER))
    p_logs = sub.add_parser("logs", help="a project's logs")
    p_logs.add_argument("project", choices=ORDER)
    p_logs.add_argument(
        "args", nargs=argparse.REMAINDER, help="passed to `docker compose logs`"
    )
    args = parser.parse_args()

    unknown = sorted(set(getattr(args, "projects", [])) - set(ORDER))
    if unknown:
        parser.error(
            f"unknown project {', '.join(unknown)}: choose from {', '.join(ORDER)}"
        )

    if args.command == "logs":
        sys.exit(compose(args.project, "logs", *args.args, check=False).returncode)
    projects = args.projects or ORDER
    if args.command == "up":
        up(projects, args.load)
    elif args.command == "down":
        down(projects, args.volumes, args.all)
    else:
        for project in [p for p in ORDER if p in projects]:
            print(f"== {project}")
            subprocess.run(
                ["docker", "compose", "-p", project, "ps", "--all"], check=False
            )


if __name__ == "__main__":
    main()
