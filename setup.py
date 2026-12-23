import re
import tomllib
from pathlib import Path

from setuptools import setup, find_packages

ROOT = Path(__file__).parent
ALL_INTEGRATIONS = "all"
# Packages an extra needs that requirements.txt never holds. pip-compile leaves setuptools out of
# the lock (an "unsafe" package), so it can't go in a requirements/*.in file without changing the
# lock. lambda-git (looker-git) imports distutils, which on Python 3.12+ comes from setuptools.
# The images install setuptools themselves; this covers `pip install mcd-agent[looker-git]`.
EXTRA_ONLY_REQUIREMENTS: dict[str, list[str]] = {"looker-git": ["setuptools"]}


_COMMENT_RE = re.compile(r"(^|\s)#.*$")


def parse_requirements(file_name: str) -> list[str]:
    """Requirement lines of a file relative to this one (comments and blank lines dropped).

    A comment starts at a `#` that begins the line or follows whitespace, so URL fragments
    such as `#subdirectory=` stay.
    """
    lines = (
        _COMMENT_RE.sub("", line).strip()
        for line in (ROOT / file_name).read_text().splitlines()
    )
    return [line for line in lines if line]


def integration_extras() -> dict[str, list[str]]:
    """One extra per integration in the manifest, from requirements/<name>.in, one per cloud
    with SDKs of its own (`cloud-<name>`, from requirements/cloud-<name>.in), plus `all`.

    The manifest names the integrations and clouds; tests/test_requirements.py checks that every
    one has its requirements file and that no other file is there.
    """
    manifest = tomllib.loads(
        (ROOT / "apollo" / "integrations" / "integrations.toml").read_text()
    )
    names = [
        *(
            f"cloud-{name}"
            for name, cloud in manifest["clouds"].items()
            if cloud["imports"]
        ),
        *manifest["integrations"],
    ]
    extras = {
        name: parse_requirements(f"requirements/{name}.in")
        + EXTRA_ONLY_REQUIREMENTS.get(name, [])
        for name in names
    }
    extras[ALL_INTEGRATIONS] = sorted({req for reqs in extras.values() for req in reqs})
    return extras


def get_long_description():
    with open(ROOT / "README.md", "r") as fh:
        return fh.read()


setup(
    name="mcd-agent",
    use_scm_version=True,
    license="https://github.com/monte-carlo-data/apollo-agent/blob/main/LICENSE.md",
    description="Monte Carlo's Agent",
    long_description=get_long_description(),
    long_description_content_type="text/markdown",
    author="Monte Carlo Data, Inc",
    author_email="info@montecarlodata.com",
    url="https://www.montecarlodata.com/",
    packages=[
        f"apollo.{p}"
        for p in find_packages(
            where="apollo", exclude=["tests*", "utils*", "examples*"]
        )
    ],
    include_package_data=True,
    # Not .py files, so listed explicitly for installs that don't pick up git-tracked
    # package data: pinned SSH host keys for Git clones (SEC-4040), and the integration
    # manifest the agent reads at run time.
    package_data={
        "apollo.integrations.git": ["known_hosts"],
        "apollo.integrations": ["integrations.toml"],
    },
    # Core only: `pip install mcd-agent` serves no integration. mcd-agent[all] installs every
    # integration (what requirements.txt pins); mcd-agent[snowflake,...] a selection.
    install_requires=parse_requirements("requirements/core.in"),
    extras_require=integration_extras(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Natural Language :: English",
        "Topic :: Software Development :: Build Tools",
        "License :: OSI Approved :: Apache Software License",
        "Programming Language :: Python :: 3.13",
    ],
    python_requires=">=3.13",
    setup_requires=["setuptools", "setuptools_scm"],
)
