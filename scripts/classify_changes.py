#!/usr/bin/env python3

"""Classify changed paths for CI without relying on path-filtered required jobs."""

from __future__ import annotations

import argparse
import os
import subprocess
from pathlib import Path


DOMAINS = {
    "jvm": (
        "pom.xml",
        "pista-",
        "examples/",
        "shell/",
        "sqls/",
    ),
    "docs": (
        "README.md",
        "CONTRIBUTING.md",
        "LICENSE",
        "NOTICE",
        "THIRD_PARTY_NOTICES",
        "docs/",
        ".github/",
    ),
    "assembly": (
        "pom.xml",
        "LICENSE",
        "NOTICE",
        "THIRD_PARTY_NOTICES",
        "pista-assembly/",
        "pista-",
        "scripts/check_assembly.py",
    ),
    "clickhouse": (
        "pista-clickhouse-meta/",
        "pista-connector/src/main/scala/com/pista/spark/sql/connector/clickhouse/",
        "pista-connector/src/test/scala/com/pista/spark/sql/connector/clickhouse/",
    ),
    "doris": (
        "pista-doris-meta/",
        "pista-connector/src/main/scala/com/pista/spark/sql/connector/doris/",
        "pista-connector/src/test/scala/com/pista/spark/sql/connector/doris/",
    ),
    "iceberg": (
        "pista-connector/src/main/scala/com/pista/spark/sql/connector/iceberg/",
        "pista-connector/src/test/scala/com/pista/spark/sql/connector/iceberg/",
        "pista-batch/src/test/scala/com/pista/spark/sql/batch/iceberg/",
    ),
    "streaming": ("pista-streaming/",),
    "submitter": (
        "pista-batch/src/main/",
        "pista-batch/pom.xml",
        "pista-batch/src/test/resources/",
        "pista-batch/src/test/scala/com/pista/spark/sql/batch/BatchSubmitterIT.scala",
        "pista-assembly/",
        "pista-metrics/src/main/",
        "pista-metrics/pom.xml",
        "shell/",
        "scripts/prepare_hosted_runner.sh",
        ".github/workflows/submitter-it.yml",
    ),
}

POLICY_PREFIXES = (".github/workflows/", ".github/actions/", "scripts/")
TARGET_DOMAINS = ("clickhouse", "doris", "iceberg")
SUBMITTER_TARGETS = ("spark", "clickhouse", "doris")
SUBMITTER_SUITES = {
    "SparkContainerIT.scala": "spark",
    "SQLPipelineSubmitterIT.scala": "spark",
    "PistaFunctionSubmitterIT.scala": "spark",
    "SparkSQLSubmitterClickHouseIT.scala": "clickhouse",
    "SparkSQLSubmitterDorisIT.scala": "doris",
}
BATCH_TEST_PREFIX = "pista-batch/src/test/scala/com/pista/spark/sql/batch/"
CONNECTOR_PREFIX = "pista-connector/"


def git_lines(root: Path, *args: str) -> list[str]:
    result = subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, text=True
    )
    return [path for path in result.stdout.split("\0") if path]


def changed_files(root: Path, base: str | None, head: str) -> list[str]:
    if not base or set(base) == {"0"}:
        return git_lines(root, "ls-files", "-z")
    subprocess.run(
        ["git", "cat-file", "-e", f"{base}^{{commit}}"], cwd=root, check=True
    )
    # Disabling rename detection makes both the deleted and added paths visible.
    return git_lines(
        root, "diff", "--no-renames", "--name-only", "-z", f"{base}...{head}"
    )


def matches(path: str, prefixes: tuple[str, ...]) -> bool:
    return any(
        path == prefix
        or ((prefix.endswith("/") or prefix == "pista-") and path.startswith(prefix))
        for prefix in prefixes
    )


def classify_paths(paths: list[str]) -> dict[str, bool]:
    values = {
        domain: any(matches(path, prefixes) for path in paths)
        for domain, prefixes in DOMAINS.items()
    }
    values["assembly"] = any(
        matches(path, DOMAINS["assembly"]) and "/src/test/" not in path
        for path in paths
    )
    values["policy"] = any(matches(path, POLICY_PREFIXES) for path in paths)
    shared = (
        "pom.xml",
        "pista-common/",
        "pista-sql/",
        "pista-test-common/",
        "pista-batch/src/main/",
        "pista-batch/pom.xml",
        "sqls/",
        "examples/",
        "scripts/run_domain_it.sh",
        "scripts/DiscoverIntegrationTests.java",
        "scripts/verify_it_reports.py",
        ".github/actions/setup-build-java/",
        ".github/workflows/ci.yml",
    )
    safe_nonruntime = (
        "README.md",
        "CONTRIBUTING.md",
        "LICENSE",
        "NOTICE",
        "THIRD_PARTY_NOTICES",
        "config/cjk-allowlist.tsv",
        "config/public-content-allowlist.tsv",
    )
    safe_policy = (
        "scripts/classify_changes.py",
        "scripts/check_required_gate.py",
        "scripts/check_assembly.py",
        "scripts/check_public_content.py",
        "scripts/check_public_license.py",
        "scripts/check_language.py",
        "scripts/check_markdown.py",
        "scripts/prepare_hosted_runner.sh",
        "scripts/tests/",
        ".github/workflows/",
    )
    known = (
        (
            "pista-common/",
            "pista-catalyst/",
            "pista-sql/",
            "pista-test-common/",
            "pista-batch/",
            "pista-streaming/",
            "pista-connector/",
            "pista-metrics/",
            "pista-clickhouse-meta/",
            "pista-doris-meta/",
            "pista-assembly/",
            "examples/",
            "shell/",
            "sqls/",
            ".github/CODEOWNERS",
            "pom.xml",
        )
        + shared
        + safe_policy
        + safe_nonruntime
    )
    unknown = any(
        not matches(path, known)
        and not (
            path.startswith("docs/") and Path(path).suffix.lower() in (".md", ".rst")
        )
        for path in paths
    )
    shared_changes = any(matches(path, shared) for path in paths)
    values["domain_all"] = (
        unknown or shared_changes or ("scripts/prepare_hosted_runner.sh" in paths)
    )
    values["connector_all"] = any(
        path.startswith(CONNECTOR_PREFIX)
        and not any(matches(path, DOMAINS[domain]) for domain in TARGET_DOMAINS)
        for path in paths
    )
    values["domain_it"] = (
        values["domain_all"]
        or values["connector_all"]
        or any(values[name] for name in TARGET_DOMAINS)
    )
    batch_suites = {
        path.removeprefix(BATCH_TEST_PREFIX)
        for path in paths
        if path.startswith(BATCH_TEST_PREFIX) and not matches(path, DOMAINS["iceberg"])
    }
    unclassified_batch_it = any(
        suite.endswith("IT.scala") and suite not in SUBMITTER_SUITES
        for suite in batch_suites
    )
    values["support"] = values["domain_all"] or unclassified_batch_it
    values["domain_it"] = values["domain_it"] or values["support"]
    all_submitter = (
        values["submitter"]
        or values["domain_all"]
        or values["connector_all"]
        or unclassified_batch_it
    )
    changed_submitter_targets = {
        SUBMITTER_SUITES[suite] for suite in batch_suites if suite in SUBMITTER_SUITES
    }
    if any(
        matches(path, ("pista-catalyst/pom.xml", "pista-catalyst/src/main/"))
        for path in paths
    ):
        changed_submitter_targets.add("spark")
    for target in SUBMITTER_TARGETS:
        domain = "iceberg" if target == "spark" else target
        values[f"submitter_{target}"] = (
            all_submitter
            or target in changed_submitter_targets
            or any(
                matches(path, DOMAINS[domain]) and "/src/test/" not in path
                for path in paths
            )
        )
    values["submitter"] = any(
        values[f"submitter_{target}"] for target in SUBMITTER_TARGETS
    )
    for domain in TARGET_DOMAINS:
        values[domain] = (
            values[domain] or values["domain_all"] or values["connector_all"]
        )
    if unknown or shared_changes:
        values["jvm"] = True
    if unknown:
        values["policy"] = True
    values["iceberg"] = values["iceberg"] and values["jvm"]
    values["assembly"] = values["assembly"] or values["submitter"]
    values["any"] = bool(paths)
    return values


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base")
    parser.add_argument("--head", default="HEAD")
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--selection",
        choices=(
            "",
            "all",
            "clickhouse",
            "doris",
            "iceberg",
            "support",
            "submitter",
            *(f"submitter-{target}" for target in SUBMITTER_TARGETS),
        ),
        default="",
    )
    args = parser.parse_args()
    root = Path.cwd()
    paths = changed_files(root, args.base, args.head)
    values = classify_paths(paths)
    if args.selection:
        for name in ("clickhouse", "doris", "iceberg", "support", "submitter"):
            values[name] = args.selection in ("all", name)
        for target in SUBMITTER_TARGETS:
            values[f"submitter_{target}"] = args.selection in (
                "all",
                "submitter",
                f"submitter-{target}",
            )
        values["submitter"] = any(
            values[f"submitter_{target}"] for target in SUBMITTER_TARGETS
        )
        values["domain_it"] = any(
            values[name] for name in ("clickhouse", "doris", "iceberg", "support")
        )
        values["assembly"] = values["submitter"]
        values["jvm"] = args.selection in ("all", "iceberg")
        values["policy"] = args.selection == "all"

    lines = [f"{name}={str(value).lower()}" for name, value in sorted(values.items())]
    lines.append(f"changed_count={len(paths)}")
    output = args.output or (
        Path(os.environ["GITHUB_OUTPUT"]) if "GITHUB_OUTPUT" in os.environ else None
    )
    if output:
        with output.open("a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
    else:
        print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
