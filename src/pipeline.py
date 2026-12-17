import argparse
from pyspark.sql import functions as F,types as T,Window
from delta.tables import DeltaTable
from src.config import spark,path,DATA,db
from src.quality import validate

COLUMNS=['event_id','meter_id','event_ts','kw','dataset']
SCHEMA=T.StructType([T.StructField(x,T.StringType()) for x in COLUMNS])

def batch(s):
    raw=(s.read.option('header',True).schema(SCHEMA).csv(str(DATA/'historical.csv'))
         .withColumn('ingested_at',F.current_timestamp()).withColumn('source',F.lit('historical.csv')))
    raw.write.format('delta').mode('overwrite').save(path('bronze_batch'))
    valid,bad=validate(s.read.format('delta').load(path('bronze_batch')))
    valid.dropDuplicates(['dataset','meter_id','event_ts']).write.format('delta').mode('overwrite').save(path('silver_batch'))
    bad.write.format('delta').mode('overwrite').save(path('quarantine_batch'))
    print('Batch quality accepted',valid.count(),'rejected',bad.count())

def publish(df,table):
    # PostgreSQL serving snapshot is replaced atomically; Spark writes a temporary table first.
    import os
    temp=table+'_stage'
    (df.write.format('jdbc').option('url','jdbc:postgresql://'+os.getenv('PGHOST','postgres')+':5432/energy')
     .option('dbtable',temp).option('user','energy').option('password',os.environ['POSTGRES_PASSWORD']).option('driver','org.postgresql.Driver').mode('overwrite').save())
    with db() as conn,conn.cursor() as cur:
        cur.execute(f'TRUNCATE {table}; INSERT INTO {table} SELECT * FROM {temp}; DROP TABLE {temp}')

def gold(s):
    b=s.read.format('delta').load(path('silver_batch')).select(*COLUMNS,'ingested_at','source')
    if DeltaTable.isDeltaTable(s,path('silver_stream')):
        b=b.unionByName(s.read.format('delta').load(path('silver_stream')).select(*COLUMNS,'ingested_at','source'))
    w=Window.partitionBy('dataset','meter_id','event_ts').orderBy(F.desc('ingested_at'),F.desc('source'),F.desc('event_id'))
    silver=b.withColumn('rank',F.row_number().over(w)).filter('rank=1').drop('rank')
    silver.write.format('delta').mode('overwrite').save(path('silver'))
    silver=s.read.format('delta').load(path('silver'));silver.createOrReplaceTempView('silver')
    hourly=s.sql('''SELECT date_trunc('hour',event_ts) AS hour_ts,meter_id,SUM(kw*0.25) AS energy_kwh,MAX(kw) AS peak_kw,COUNT(*) AS readings,dataset FROM silver GROUP BY 1,2,6''')
    cube=s.sql('''SELECT CAST(event_ts AS DATE) AS day,meter_id,SUM(kw*0.25) AS energy_kwh,MAX(kw) AS peak_kw,COUNT(*) AS readings,dataset FROM silver GROUP BY CUBE(CAST(event_ts AS DATE),meter_id),dataset''')
    for name,df in [('gold_hourly',hourly),('gold_cube',cube)]:
        df.write.format('delta').mode('overwrite').save(path(name));publish(s.read.format('delta').load(path(name)),name)
    print('Gold snapshots published')

def main():
    p=argparse.ArgumentParser();p.add_argument('stage',choices=['batch','gold']);a=p.parse_args();s=spark(a.stage)
    try: globals()[a.stage](s)
    finally:s.stop()
if __name__=='__main__':main()
