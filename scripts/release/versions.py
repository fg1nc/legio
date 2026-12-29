"""Plan the release and subsequent development versions without touching Git."""
import re

NUMBER = r"(0|[1-9][0-9]*)"
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
# A release candidate of X.Y.Z is X.Y.Z-RCn, n from 1. Maven, SemVer (Helm, OCI tags) and, as X.Y.ZrcN,
# PEP 440 order it before X.Y.Z. Past RC9, SemVer compares RC10 before RC2.
CANDIDATE = r"-RC([1-9][0-9]*)"
PARTS = ("major", "minor", "patch")


def format_version(version):
    return ".".join(map(str, version))


def bump(version, part):
    index = PARTS.index(part)
    return version[:index] + (version[index] + 1,) + (0,) * (2 - index)


def version_property(text):
    keys = list(re.finditer(r"(?m)^[ \t]*version(?=[ \t:=\r\n]|$)", text))
    if len(keys) != 1:
        raise ValueError("Expected exactly one version property")
    current = re.compile(
        r"[ \t]*=[ \t]*" + VERSION + r"(?:-SNAPSHOT|-RC[1-9][0-9]*)?(?=\r?$)", re.M
    ).match(text, keys[0].end())
    if not current:
        raise ValueError("Expected version=X.Y.Z, X.Y.Z-RCn or X.Y.Z-SNAPSHOT")
    return current


def current_version(properties):
    current = version_property(properties)
    return properties[current.start(1):current.end()]


def python_version(properties):
    """Stable releases keep their exact number. A SNAPSHOT and a release candidate precede the stable release."""
    return current_version(properties).replace("-SNAPSHOT", ".dev0").replace("-RC", "rc")


def with_version(text, value):
    current = version_property(text)
    return text[:current.start(1)] + value + text[current.end():]


def plan(previous, part, next_part, candidate=None):
    """The version to tag and the development version main returns to.

    With a candidate number, the tag is X.Y.Z-RCn and main goes back to X.Y.Z-SNAPSHOT: the final is still to come.
    """
    if previous is None:
        if part != "minor":
            raise ValueError("No previous release tag: use './release minor' to prepare 0.9.0")
        released = (0, 9, 0)
        next_part = next_part or "patch"
    else:
        released = bump(previous, part)
    if candidate:
        return f"{format_version(released)}-RC{candidate}", format_version(released) + "-SNAPSHOT"
    return format_version(released), format_version(bump(released, next_part or part)) + "-SNAPSHOT"
