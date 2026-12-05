"""docling-serve runs our patched image, never upstream's.

The patch (parsing/src/patches/docling_serve/app.py) registers the QueueLimitExceededError
-> 429 handler upstream still lacks; an upstream tag in a compose file would
silently drop it. Static checks over the compose files, no Docker needed.

The compose files are hand-written two-space YAML and the repo has no YAML
library, so this reads `services:` -> `<name>:` -> `image:` by indentation.
Each check first asserts it found what it looks for, so a format change makes
it fail loudly instead of passing on nothing.
"""

import os
import re
from pathlib import Path

PATCHED = "docling-serve-ray-patched:"
DOCLING_SERVICES = ("ray-head", "ray-worker", "docling-serve")


def _root() -> Path:
    if "TEST_SRCDIR" in os.environ:
        return Path(os.environ["TEST_SRCDIR"]) / "_main"
    return Path(__file__).resolve().parents[3]


ROOT = _root()
PARSING = ROOT / "parsing" / "docker-compose.yml"
CPU_OVERLAY = ROOT / "parsing" / "docker-compose.cpu.yml"
ALL_COMPOSE = [
    ROOT / "infra" / "docker-compose.yml",
    PARSING,
    CPU_OVERLAY,
    ROOT / "orchestration" / "docker-compose.yml",
    ROOT / "ingestion" / "docpipe" / "docker-compose.yml",
    ROOT / "orchestration" / "tests" / "system" / "docker-compose.override.yml",
    ROOT / "parsing" / "tests" / "integration" / "docker-compose.override.yml",
]


def service_images(path: Path) -> dict[str, str | None]:
    """Map each top-level service to its `image:` (None if it sets none)."""
    images: dict[str, str | None] = {}
    in_services = False
    current = None
    for line in path.read_text().splitlines():
        if re.match(r"^\S", line):
            in_services = line.startswith("services:")
            current = None
            continue
        if not in_services:
            continue
        if m := re.match(r"^  ([\w.-]+):\s*$", line):
            current = m.group(1)
            images[current] = None
        elif current and (m := re.match(r"^    image:\s*(\S+)", line)):
            images[current] = m.group(1).strip("\"'")
    return images


def test_parsing_stack_runs_the_patched_image():
    images = service_images(PARSING)
    for service in DOCLING_SERVICES:
        assert service in images, f"{service} missing from {PARSING.name}"
        assert (images[service] or "").startswith(
            PATCHED
        ), f"{service} runs {images[service]!r}, not the patched image"


def test_cpu_overlay_swaps_in_the_patched_cpu_variant():
    images = service_images(CPU_OVERLAY)
    for service in DOCLING_SERVICES:
        image = images.get(service) or ""
        assert image.startswith(PATCHED) and image.endswith(
            "-cpu"
        ), f"CPU overlay: {service} runs {image!r}, not the patched -cpu image"


def test_no_compose_file_names_an_upstream_docling_image():
    scanned = 0
    for path in ALL_COMPOSE:
        for service, image in service_images(path).items():
            if image is None:
                continue
            scanned += 1
            assert (
                "docling-project/" not in image
            ), f"{path.relative_to(ROOT)}: {service} pulls upstream {image}"
            if "docling-serve" in image:
                assert image.startswith("docling-serve-ray-"), (
                    f"{path.relative_to(ROOT)}: {service} runs {image}, "
                    "not one of this repo's docling-serve-ray-* images"
                )
    assert scanned >= 10, f"only {scanned} images found; parser out of date?"
