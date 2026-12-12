"""Roda mais um dia do legado e despeja o log de CDC e a foto da origem no volume."""

import argparse

from pyspark.sql import SparkSession

from migration.config import from_args
from migration.legacy import LegacySystem, next_batch_number, write_batch

cfg = from_args()
parser = argparse.ArgumentParser()
parser.add_argument("--days", type=int, default=1, help="quantos dias de operação simular")
args, _ = parser.parse_known_args()

spark = SparkSession.builder.getOrCreate()
catalog, schema = cfg.catalog, cfg.schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")

legacy = LegacySystem()
first = next_batch_number(cfg.landing_path)
for number in range(first, first + args.days):
    result = legacy.run_until(number)
    write_batch(result, cfg.landing_path)
    print(f"dia {number}: {result.counts()}")
