# -*- coding: utf-8 -*-
"""
Initialisation centralisée de la SparkSession (exécution locale sans HDFS).
"""

import os
import sys
from pyspark.sql import SparkSession

from src.cleaning_config import (
    SPARK_APP_NAME,
    SPARK_DRIVER_MEMORY,
    SPARK_MASTER,
    SPARK_SHUFFLE_PARTITIONS,
)


def get_spark_session(
    app_name: str = SPARK_APP_NAME,
    master: str = SPARK_MASTER,
    driver_memory: str = SPARK_DRIVER_MEMORY,
) -> SparkSession:
    """Crée et retourne une SparkSession configurée pour PySpark en local."""
    # Force les workers Python à utiliser le même interpréteur que le driver
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
