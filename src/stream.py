import os,time
from pyspark.sql import functions as F,types as T
from src.config import spark,path,db
from src.connector import register
from src.quality import validate
from src.pipeline import COLUMNS
from delta.tables import DeltaTable
from psycopg2.extras import execute_values

AFTER=T.StructType([T.StructField('event_id',T.StringType()),T.StructField('meter_id',T.StringType()),T.StructField('event_ts',T.StringType()),T.StructField('kw',T.DoubleType()),T.StructField('dataset',T.StringType())])
ENVELOPE=T.StructType([T.StructField('after',AFTER),T.StructField('op',T.StringType()),T.StructField('ts_ms',T.LongType())])

def append(df,name,batch_id):
    (df.write.format('delta').mode('append').option('txnAppId','energy-stream-'+name).option('txnVersion',batch_id).save(path(name)))

def microbatch(raw,batch_id):
    raw=raw.persist();n=raw.count()
    if not n: raw.unpersist();return
    append(raw,'bronze_stream',batch_id)
    parsed=(raw.withColumn('cdc',F.from_json('payload',ENVELOPE)).select('cdc.after.*','ingested_at','source'))
    valid,bad=validate(parsed);valid=valid.dropDuplicates(['event_id']).persist();bad=bad.persist();nv=valid.count();nb=bad.count()
    append(bad,'quarantine_stream',batch_id)
    # Merge into Silver so a replay/retry does not inflate energy totals.
    if not DeltaTable.isDeltaTable(raw.sparkSession,path('silver_stream')):
        valid.write.format('delta').mode('append').save(path('silver_stream'))
    else:
        DeltaTable.forPath(raw.sparkSession,path('silver_stream')).alias('t').merge(valid.alias('s'),'t.event_id=s.event_id').whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    values=[tuple(r[c] for c in COLUMNS) for r in valid.select(*COLUMNS).toLocalIterator()]
    with db() as conn,conn.cursor() as cur:
        if values: execute_values(cur,'INSERT INTO live_readings(event_id,meter_id,event_ts,kw,dataset) VALUES %s ON CONFLICT(event_id) DO UPDATE SET kw=excluded.kw,received_at=now()',values)
        lag=raw.select(F.avg(F.unix_timestamp('ingested_at')-F.unix_timestamp('kafka_ts'))).first()[0]
        cur.execute('INSERT INTO pipeline_metrics(batch_id,received,accepted,rejected,lag_seconds) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(batch_id) DO UPDATE SET observed_at=now(),received=excluded.received,accepted=excluded.accepted,rejected=excluded.rejected,lag_seconds=excluded.lag_seconds',(batch_id,n,nv,nb,lag))
    print(f'CDC batch={batch_id} received={n} accepted={nv} rejected={nb}',flush=True)
    valid.unpersist();bad.unpersist();raw.unpersist()

def main():
    register();s=spark('energy-stream')
    # Kafka topic is created by the broker when the first CDC event arrives.
    raw=(s.readStream.format('kafka').option('kafka.bootstrap.servers',os.getenv('KAFKA_BOOTSTRAP','kafka:9092')).option('subscribe','energy.public.readings').option('startingOffsets','earliest').option('maxOffsetsPerTrigger',10000).load()
         .select(F.col('key').cast('string').alias('key'),F.col('value').cast('string').alias('payload'),'topic','partition','offset',F.col('timestamp').alias('kafka_ts')).withColumn('ingested_at',F.current_timestamp()).withColumn('source',F.lit('debezium')))
    q=raw.writeStream.foreachBatch(microbatch).option('checkpointLocation',path('checkpoint')).trigger(processingTime='10 seconds').start();q.awaitTermination()
if __name__=='__main__':main()
