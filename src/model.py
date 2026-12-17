"""Forecast total energy of the next complete hour; temporal holdout and persistence baseline."""
import math,datetime as dt
from pyspark.sql import functions as F,Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression,RandomForestRegressor,GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline
from src.config import spark,path
from src.pipeline import publish
import mlflow,mlflow.spark

FEATURES=['energy','lag1','lag24','mean6','hour_sin','hour_cos','weekday']

def features(s):
    h=s.read.format('delta').load(path('gold_hourly'))
    # One dataset per run; multiple sources may coexist after experimentation.
    dataset=s.read.format('delta').load(path('silver_batch')).select('dataset').distinct().first()[0]
    h=h.filter(F.col('dataset')==dataset)
    meter_count=h.select('meter_id').distinct().count()
    h=(h.groupBy('hour_ts').agg(F.sum('energy_kwh').alias('energy'),F.count('*').alias('meters'),F.min('readings').alias('min_readings'))
       .filter((F.col('meters')==meter_count)&(F.col('min_readings')==4)))
    # A time-indexed window ensures missing hours are not interpreted as consecutive.
    w=Window.orderBy('hour_ts'); r=Window.orderBy(F.col('hour_ts').cast('long')).rangeBetween(-5*3600,0)
    x=h.withColumn('prev_ts',F.lag('hour_ts',24).over(w)).withColumn('lag1',F.lag('energy',1).over(w)).withColumn('lag24',F.lag('energy',24).over(w)).withColumn('mean6',F.avg('energy').over(r)).withColumn('n6',F.count('*').over(r)).withColumn('target_hour',F.expr('hour_ts + INTERVAL 1 HOUR')).withColumn('next_ts',F.lead('hour_ts').over(w)).withColumn('next_energy',F.lead('energy').over(w)).withColumn('label',F.when(F.col('next_ts')==F.col('target_hour'),F.col('next_energy')))
    x=x.filter((F.col('hour_ts').cast('long')-F.col('prev_ts').cast('long')==86400)&(F.col('n6')==6)).withColumn('hour_sin',F.sin(F.hour('target_hour')*2*math.pi/24)).withColumn('hour_cos',F.cos(F.hour('target_hour')*2*math.pi/24)).withColumn('weekday',F.dayofweek('target_hour').cast('double'))
    return x,dataset

def main():
    s=spark('forecast')
    try:
        x,dataset=features(s); x=x.cache(); labeled=x.dropna(subset=FEATURES+['label']).cache(); n=labeled.count()
        if n<100:raise ValueError('At least 100 labeled complete hours required')
        ordered=labeled.orderBy('target_hour').select('target_hour').collect(); val_split=ordered[int(n*.7)][0];split=ordered[int(n*.85)][0]
        train=labeled.filter(F.col('target_hour')<val_split);val=labeled.filter((F.col('target_hour')>=val_split)&(F.col('target_hour')<split)).cache();test=labeled.filter(F.col('target_hour')>=split).cache();nt=test.count()
        mlflow.set_experiment('energy-hourly-forecast'); metrics=[];best=None
        candidates=[('persistence',None),('linear',LinearRegression(maxIter=40,regParam=.01)),('random_forest',RandomForestRegressor(numTrees=40,maxDepth=6,seed=42)),('gbt',GBTRegressor(maxIter=35,maxDepth=4,seed=42))]
        for name,est in candidates:
            with mlflow.start_run(run_name=name):
                mlflow.log_params({'dataset':dataset,'split':str(split),'train_rows':train.count(),'validation_rows':val.count(),'test_rows':nt,'horizon_hours':1})
                model=Pipeline(stages=[VectorAssembler(inputCols=FEATURES,outputCol='features'),est]).fit(train) if est else None
                vp=model.transform(val) if model else val.withColumn('prediction',F.col('energy'))
                vr=RegressionEvaluator(metricName='rmse').evaluate(vp);mlflow.log_metric('validation_rmse',vr)
                pred=model.transform(test) if model else test.withColumn('prediction',F.col('energy'))
                pred=pred.cache();vals={k:RegressionEvaluator(metricName=k).evaluate(pred) for k in ['mae','rmse','r2']}; mlflow.log_metrics(vals)
                if model:mlflow.spark.log_model(model,'model')
                metrics.append((name,vals['mae'],vals['rmse'],vals['r2'],split,nt,dataset));print(name,vals,flush=True)
                # Select only on validation; test is never used for selection.
                if best is None or vr<best[0]:best=(vr,name,model)
                pred.unpersist()
        m=s.createDataFrame(metrics,'model string,mae double,rmse double,r2 double,split_ts timestamp,test_rows long,dataset string');m.write.format('delta').mode('overwrite').save(path('model_metrics'));publish(m,'model_metrics')
        last=x.dropna(subset=FEATURES).orderBy(F.desc('hour_ts')).limit(1)
        pred=best[2].transform(last) if best[2] else last.withColumn('prediction',F.col('energy'))
        out=pred.select('target_hour',F.greatest(F.lit(0.0),F.col('prediction')).alias('predicted_kwh'),F.lit(best[1]).alias('model'),F.lit(dataset).alias('dataset'))
        out.write.format('delta').mode('overwrite').save(path('forecasts'));publish(out,'forecasts');out.show(truncate=False)
    finally:s.stop()
if __name__=='__main__':main()
