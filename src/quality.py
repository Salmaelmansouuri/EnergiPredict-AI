"""GE validates the candidate Silver records, rejects remain in Delta quarantine."""
from pyspark.sql import functions as F
from great_expectations.dataset import SparkDFDataset

def validate(df):
    typed=(df.withColumn('event_ts',F.to_timestamp('event_ts'))
           .withColumn('kw',F.col('kw').cast('double')))
    condition=(F.col('event_id').isNotNull() & F.col('meter_id').rlike('^MT[0-9]+$') & F.col('event_ts').isNotNull() & F.col('kw').isNotNull() & ~F.isnan('kw') & (F.col('kw')>=0) & (F.col('kw')<1e8) & F.col('dataset').isin('uci','synthetic') & (F.minute('event_ts')%15==0) & (F.second('event_ts')==0))
    valid=typed.filter(F.coalesce(condition,F.lit(False)))
    rejected=typed.filter(~F.coalesce(condition,F.lit(False)))
    # GE is a publication gate; invalid records are quarantined before it.
    candidate=SparkDFDataset(valid)
    checks=[candidate.expect_column_values_to_not_be_null(c) for c in ['event_id','meter_id','event_ts','kw','dataset']]
    checks += [candidate.expect_column_values_to_be_between('kw',min_value=0,max_value=1e8),candidate.expect_column_values_to_match_regex('meter_id','^MT[0-9]+$'),candidate.expect_column_values_to_be_in_set('dataset',['uci','synthetic'])]
    if not all(c.success for c in checks): raise RuntimeError('Great Expectations publication gate failed')
    return valid,rejected
