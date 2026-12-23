"""Coverage checks reject reports that cannot prove the selected tests ran."""

from __future__ import annotations

import base64
import os
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verify_it_reports import verify


def test_discovery_and_execution_must_match(tmp_path: Path) -> None:
    directory = tmp_path / "module/target/pista-it-example"
    directory.mkdir(parents=True)

    def encode(value: str) -> str:
        return base64.b64encode(value.encode()).decode()

    row = f"doris\t{encode('example.Suite')}\t{encode('writes data')}\n"
    external = f"external\t{encode('com.pista.spark.sql.batch.iceberg.SparkSQLSubmitterIcebergRestIT')}\n"
    (directory / "discovered.tsv").write_text(row + external, encoding="utf-8")
    verify(tmp_path, "doris", directory.name, True)
    with pytest.raises(ValueError, match="missing"):
        verify(tmp_path, "doris", directory.name, False)
    report = directory / "TEST-example.xml"
    report.write_text(
        '<testsuite errors="0" failures="0"><testcase classname="example.Suite" name="writes data"/></testsuite>',
        encoding="utf-8",
    )
    verify(tmp_path, "doris", directory.name, False)
    report.write_text('<testsuite errors="1" failures="0"/>', encoding="utf-8")
    with pytest.raises(ValueError, match="aborted"):
        verify(tmp_path, "doris", directory.name, False)
    report.write_text(
        '<testsuite errors="0" failures="0"><testcase classname="example.Suite" name="writes data"/><testcase classname="example.Suite" name="writes data"/></testsuite>',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="repeated"):
        verify(tmp_path, "doris", directory.name, False)
    report.write_text(
        '<testsuite errors="0" failures="0"><testcase classname="example.Suite" name="writes data"><skipped/></testcase></testsuite>',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Non-successful"):
        verify(tmp_path, "doris", directory.name, False)
    (directory / "discovered.tsv").write_text(row + row + external, encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate discovered"):
        verify(tmp_path, "doris", directory.name, True)


def test_jvm_reports_verify_iceberg_alongside_other_suites(tmp_path: Path) -> None:
    directory = tmp_path / "module/target/pista-it-jvm"
    directory.mkdir(parents=True)
    rows = [
        ("iceberg", "example.IcebergSuite", "commits data"),
        ("doris", "example.DorisIT", "writes data"),
        (
            "external",
            "com.pista.spark.sql.batch.iceberg.SparkSQLSubmitterIcebergRestIT",
        ),
    ]
    (directory / "discovered.tsv").write_text(
        "\n".join(
            "\t".join(
                [
                    shard,
                    *(base64.b64encode(part.encode()).decode() for part in identity),
                ]
            )
            for shard, *identity in rows
        ),
        encoding="utf-8",
    )
    report = directory / "TEST-example.xml"
    unit = '<testcase classname="example.UnitSuite" name="validates input"/>'
    iceberg = '<testcase classname="example.IcebergSuite" name="commits data"/>'
    doris = '<testcase classname="example.DorisIT" name="writes data"/>'
    report.write_text(f"<testsuite>{unit}{iceberg}</testsuite>", encoding="utf-8")
    verify(tmp_path, "iceberg", directory.name, False, jvm=True)
    with pytest.raises(ValueError, match="extra"):
        verify(tmp_path, "iceberg", directory.name, False)

    for cases, failure in ((unit, "missing"), (iceberg + doris, "extra")):
        report.write_text(f"<testsuite>{cases}</testsuite>", encoding="utf-8")
        with pytest.raises(ValueError, match=failure):
            verify(tmp_path, "iceberg", directory.name, False, jvm=True)


def test_submitter_group_reads_shared_inventory_and_rejects_other_targets(
    tmp_path: Path,
) -> None:
    inventory = tmp_path / "batch/target/pista-it-jvm-shared"
    report_dir = inventory.with_name("pista-it-submit")
    inventory.mkdir(parents=True)
    report_dir.mkdir()
    rows = [
        ("submitter-spark", "example.SparkSuite", "runs SQL"),
        ("submitter-clickhouse", "example.ClickHouseSuite", "writes data"),
        ("submitter-doris", "example.DorisSuite", "writes data"),
        (
            "external",
            "com.pista.spark.sql.batch.iceberg.SparkSQLSubmitterIcebergRestIT",
        ),
    ]
    (inventory / "discovered.tsv").write_text(
        "\n".join(
            "\t".join(
                [
                    shard,
                    *(base64.b64encode(part.encode()).decode() for part in identity),
                ]
            )
            for shard, *identity in rows
        ),
        encoding="utf-8",
    )
    spark, clickhouse, doris = (
        f'<testcase classname="{suite}" name="{test}"/>' for _, suite, test in rows[:3]
    )
    report = report_dir / "TEST-submit.xml"
    for cases, failure in (
        (spark + clickhouse, None),
        (spark + clickhouse + doris, "extra"),
        (spark, "missing"),
    ):
        report.write_text(f"<testsuite>{cases}</testsuite>", encoding="utf-8")
        if failure is None:
            verify(
                tmp_path,
                "submitter-standard",
                report_dir.name,
                False,
                inventory_directory=inventory.name,
            )
        else:
            with pytest.raises(ValueError, match=failure):
                verify(
                    tmp_path,
                    "submitter-standard",
                    report_dir.name,
                    False,
                    inventory_directory=inventory.name,
                )


@pytest.mark.parametrize("shared", [False, True])
def test_submitter_uses_one_maven_test_lifecycle(tmp_path: Path, shared: bool) -> None:
    script = Path(__file__).resolve().parents[1] / "run_domain_it.sh"
    for name in ("mvnw", "python3"):
        tool = tmp_path / name
        tool.write_text(
            f'#!/bin/sh\nprintf "%s\\n" "{name} $*" >> calls\n', encoding="utf-8"
        )
        tool.chmod(0o755)
    process = subprocess.run(
        ["bash", str(script), "submitter-doris"],
        cwd=tmp_path,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:/usr/bin:/bin",
            "PISTA_JVM_REPORT": "pista-it-jvm-shared" if shared else "",
        },
        capture_output=True,
        text=True,
    )
    assert process.returncode == 0, process.stderr
    calls = (tmp_path / "calls").read_text(encoding="utf-8").splitlines()
    maven_calls = [line for line in calls if line.startswith("mvnw ")]
    assert len(maven_calls) == 1
    command = maven_calls[0]
    assert " -B test " in command
    assert " -Dpista.it.submitter.tags=com.pista.DorisSubmitterIT" in command
    profile = "submitter-it" if shared else "ci-discovery,submitter-it"
    assert f" -P{profile}" in command
    assert len(calls) == (3 if shared else 2)
    if shared:
        assert "--inventory-directory pista-it-jvm-shared --before" in calls[0]
        assert "--inventory-directory pista-it-jvm-shared" in calls[-1]
