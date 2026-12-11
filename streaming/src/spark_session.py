"""Shared SparkSession builder for Member 2."""

import os
import shutil
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
JARS_DIR = ROOT / "jars"
# Spark/Java on Windows breaks on non-ASCII project paths; stage jars here.
ASCII_JARS_DIR = Path(os.environ.get("CDR_SPARK_JARS", r"C:\hadoop\spark-kafka-jars"))


def ensure_hadoop_home() -> None:
    if os.environ.get("HADOOP_HOME"):
        return
    candidate = Path(r"C:\hadoop")
    if (candidate / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(candidate)
        os.environ["PATH"] = str(candidate / "bin") + os.pathsep + os.environ.get(
            "PATH", ""
        )


def ensure_pyspark_python() -> None:
    """Point Spark workers at a real Python (avoid Windows Store stub)."""
    import sys

    exe = sys.executable
    if not exe:
        return
    os.environ.setdefault("PYSPARK_PYTHON", exe)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", exe)


def _needs_ascii_staging(path: Path) -> bool:
    try:
        str(path).encode("ascii")
        return False
    except UnicodeEncodeError:
        return True


def kafka_jars_path() -> str:
    jars = sorted(JARS_DIR.glob("*.jar"))
    if not jars:
        raise FileNotFoundError(
            f"No Kafka jars found in {JARS_DIR}. "
            "Run: python streaming/scripts/download_kafka_jars.py"
        )

    if _needs_ascii_staging(JARS_DIR):
        ASCII_JARS_DIR.mkdir(parents=True, exist_ok=True)
        staged = []
        for src in jars:
            dest = ASCII_JARS_DIR / src.name
            if not dest.exists() or dest.stat().st_size != src.stat().st_size:
                shutil.copy2(src, dest)
            staged.append(dest)
        jars = staged

    # Spark on Windows accepts comma-separated jar paths.
    return ",".join(str(p.resolve()) for p in jars)


def build_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    ensure_hadoop_home()
    ensure_pyspark_python()
    # Keep event-time math stable on Windows local TZ (e.g. +03:30).
    os.environ.setdefault("TZ", "UTC")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
    )
    if with_kafka:
        builder = builder.config("spark.jars", kafka_jars_path())
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark
