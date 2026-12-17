import os
from pathlib import Path
ROOT=Path(os.environ.get('ENERGY_ROOT', Path(__file__).resolve().parents[1]))
DATA=ROOT/'data'
WH=ROOT/'warehouse'
DATA.mkdir(exist_ok=True); WH.mkdir(exist_ok=True)

def db(reader=False):
    import psycopg2
    return psycopg2.connect(host=os.getenv('PGHOST','localhost'), dbname=os.getenv('PGDATABASE','energy'), user='energy_reader' if reader else os.getenv('PGUSER','energy'), password=os.environ['DASHBOARD_PASSWORD' if reader else 'POSTGRES_PASSWORD'])

def spark(name):
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    b=(SparkSession.builder.master(os.getenv('SPARK_MASTER','local[2]')).appName(name)
       .config('spark.driver.memory',os.getenv('SPARK_MEMORY','2g'))
       .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
       .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
       .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','8')
       .config('spark.ui.enabled','false'))
    return configure_spark_with_delta_pip(b, extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3','org.postgresql:postgresql:42.7.4']).getOrCreate()

def path(name): return str(WH/name)
