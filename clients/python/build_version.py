"""Hatchling version source for both a Legio checkout and an unpacked sdist."""

import os
from email.parser import BytesHeaderParser
from pathlib import Path
from runpy import run_path


def version():
    project = Path(__file__).resolve().parent
    metadata = project / "PKG-INFO"
    if metadata.is_file():
        # A source archive must rebuild without Gradle files or a Git checkout.
        with metadata.open("rb") as stream:
            return BytesHeaderParser().parse(stream)["Version"]

    root = project.parents[1]
    release = run_path(str(root / "scripts/release/versions.py"))
    properties = (root / "gradle.properties").read_text(encoding="utf-8")
    # Release uses the tag as Gradle's -Pversion, including for a manually tagged commit.
    if override := os.environ.get("LEGIO_BUILD_VERSION"):
        properties = release["with_version"](properties, override)
    return release["python_version"](properties)
