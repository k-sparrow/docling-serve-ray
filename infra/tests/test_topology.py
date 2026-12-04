"""Which services sit on which shared network, across every project.

Shared networks are the only paths between projects (infra/README.md), so a
new cross-project connection has to be added to EXPECTED here, on purpose.
Static, no Docker: reads the compose files, so it runs in `bazel test //...`.
"""

import os
import re
from collections import defaultdict
from pathlib import Path

import yaml


def _root() -> Path:
    if "TEST_SRCDIR" in os.environ:
        return Path(os.environ["TEST_SRCDIR"]) / "_main"
    return Path(__file__).resolve().parents[2]


ROOT = _root()
COMPOSE = {
    "infra": ROOT / "infra" / "docker-compose.yml",
    "parsing": ROOT / "parsing" / "docker-compose.yml",
    "orchestration": ROOT / "orchestration" / "docker-compose.yml",
    "ingestion": ROOT / "ingestion" / "docpipe" / "docker-compose.yml",
}

# Shared network (default name) -> owning project.
OWNER = {
    "infra-parsing": "infra",
    "infra-orchestration": "infra",
    "infra-ingestion": "infra",
    "parsing-api": "parsing",
}

# Shared network -> project -> its services on it.
EXPECTED = {
    "infra-parsing": {
        "infra": {"minio"},
        "parsing": {"s3-init", "ray-worker", "facade"},
    },
    "infra-orchestration": {
        "infra": {"minio"},
        "orchestration": {"s3-init", "worker"},
    },
    "infra-ingestion": {
        "infra": {"minio"},
        "ingestion": {"docpipe-api", "docpipe-worker"},
    },
    "parsing-api": {
        "parsing": {"docling-serve", "ray-worker"},
        "orchestration": {"worker", "callback-relay"},
    },
}

# Each project's databases: on its own default network and nothing else.
PRIVATE = {
    "parsing": ["redis"],
    "orchestration": ["postgres"],
    "ingestion": ["postgres"],
}

_DEFAULTED = re.compile(r"\$\{\w+:-([^}]*)\}")


def _load(project: str) -> dict:
    return yaml.safe_load(COMPOSE[project].read_text())


def _network_name(doc: dict, key: str) -> str:
    """A network key's name as deployed, with ${VAR:-default}s at their
    defaults."""
    spec = (doc.get("networks") or {}).get(key) or {}
    name = spec.get("name") or f"{doc['name']}_{key}"
    return _DEFAULTED.sub(lambda m: m.group(1), name)


def memberships(project: str) -> dict[str, set[str]]:
    """Network name -> the project's services on it."""
    doc = _load(project)
    out: dict[str, set[str]] = defaultdict(set)
    for service, spec in doc["services"].items():
        for key in spec.get("networks") or ["default"]:
            out[_network_name(doc, key)].add(service)
    return out


def test_found_every_project():
    for project in COMPOSE:
        assert memberships(project), f"no services parsed for {project}"


def test_shared_networks_have_exactly_the_expected_members():
    actual: dict[str, dict[str, set[str]]] = defaultdict(dict)
    for project in COMPOSE:
        for network, services in memberships(project).items():
            if network in EXPECTED:
                actual[network][project] = services
    assert dict(actual) == EXPECTED


def test_projects_use_only_their_default_network_and_shared_ones():
    for project in COMPOSE:
        default = f"{_load(project)['name']}_default"
        for network in memberships(project):
            assert (
                network == default or network in EXPECTED
            ), f"{project} joins {network}, which is neither its own nor shared"


def test_shared_networks_are_internal_and_owned_by_one_project():
    for network, owner in OWNER.items():
        for project in COMPOSE:
            doc = _load(project)
            for key, spec in (doc.get("networks") or {}).items():
                if _network_name(doc, key) != network:
                    continue
                spec = spec or {}
                if project == owner:
                    assert not spec.get("external"), f"{owner} must create {network}"
                    assert spec.get("internal"), f"{network} must be internal"
                else:
                    assert spec.get(
                        "external"
                    ), f"{project} must join {network} as external"


def test_databases_stay_private():
    for project, services in PRIVATE.items():
        default = f"{_load(project)['name']}_default"
        for service in services:
            on = {
                n for n, members in memberships(project).items() if service in members
            }
            assert on == {default}, f"{project}/{service} is on {sorted(on)}"


def test_no_service_sees_one_name_from_two_projects():
    # A container on several networks resolves a service name on any of them:
    # the same name from two projects would be ambiguous. Infra's own services
    # are exempt: they sit on every consumer's network but only accept
    # connections, never resolve a consumer (MinIO sees each project's
    # `s3-init`, harmlessly).
    members = {project: memberships(project) for project in COMPOSE}
    on_network: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for project, networks in members.items():
        for network, services in networks.items():
            on_network[network] += [(project, s) for s in services]
    for project, networks in members.items():
        if project == "infra":
            continue
        for service in {s for services in networks.values() for s in services}:
            seen: dict[str, str] = {}
            for network, services in networks.items():
                if service not in services:
                    continue
                for other_project, name in on_network[network]:
                    assert seen.setdefault(name, other_project) == other_project, (
                        f"{project}/{service} sees `{name}` from both "
                        f"{seen[name]} and {other_project}"
                    )
