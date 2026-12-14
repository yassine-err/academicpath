"""Shared SparkSession factory for AcademicPath.

Handles local Windows configuration (Java/Hadoop/PySpark jar alignment and
spark.local.dir routing to F:/AcademicPath_data/spark_tmp) and works
transparently on Databricks or Linux environments.
"""

import os
import platform
from pyspark.sql import SparkSession

from src.config import SPARK_TMP_DIR, ensure_runtime_dirs


def _configure_windows_env() -> None:
    """Align JAVA_HOME, HADOOP_HOME, SPARK_HOME, and temp dirs on Windows."""
    if platform.system() != "Windows":
        return

    ensure_runtime_dirs()

    # Avoid jar mismatch when a separate SPARK_HOME points to an older Spark build
    spark_home = os.environ.get("SPARK_HOME", "")
    if spark_home and "3.5" in spark_home:
        os.environ.pop("SPARK_HOME", None)

    jdk21 = r"C:\Program Files\Java\jdk-21"
    if os.path.isdir(jdk21) and "jdk-11" in os.environ.get("JAVA_HOME", ""):
        os.environ["JAVA_HOME"] = jdk21

    hadoop_home = r"C:\hadoop"
    if os.path.isdir(hadoop_home) and not os.environ.get("HADOOP_HOME"):
        os.environ["HADOOP_HOME"] = hadoop_home

    # Route JVM/Spark temp files away from C:
    tmp_str = str(SPARK_TMP_DIR)
    os.environ["TEMP"] = tmp_str
    os.environ["TMP"] = tmp_str


def get_spark_session(app_name: str = "AcademicPath", master: str = "local[*]") -> SparkSession:
    """Return an active SparkSession configured for AcademicPath."""
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    _configure_windows_env()
    ensure_runtime_dirs()

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.local.dir", str(SPARK_TMP_DIR))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.driver.memory", "2g")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
