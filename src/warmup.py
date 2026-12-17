from pyspark.sql import SparkSession
s=SparkSession.builder.master('local[1]').appName('dependency-warmup').getOrCreate()
s.range(1).count()
s.stop()
