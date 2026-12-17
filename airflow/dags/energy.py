from datetime import datetime,timedelta
import os,json,urllib.request
from airflow import DAG
from airflow.operators.python import PythonOperator

def run(stage):
    req=urllib.request.Request('http://worker:8000/jobs/'+stage,data=b'',headers={'X-Token':os.environ['ORCHESTRATOR_TOKEN']},method='POST')
    with urllib.request.urlopen(req,timeout=7300) as r: print(json.load(r))
with DAG('energipredict_lambda',start_date=datetime(2026,1,1),schedule=None,catchup=False,max_active_runs=1,default_args={'retries':1,'retry_delay':timedelta(seconds=30)},tags=['energy','lambda','delta']) as dag:
    tasks=[PythonOperator(task_id=x,python_callable=run,op_args=[x],execution_timeout=timedelta(hours=3)) for x in ['register','batch','gold','ml']]
    tasks[0] >> tasks[1] >> tasks[2] >> tasks[3]
with DAG('energipredict_refresh',start_date=datetime(2026,1,1),schedule=None,catchup=False,max_active_runs=1,tags=['energy','stream']) as refresh:
    g=PythonOperator(task_id='reconcile_gold',python_callable=run,op_args=['gold']);m=PythonOperator(task_id='update_forecast',python_callable=run,op_args=['ml']);g>>m

with DAG('energipredict_end_to_end',start_date=datetime(2026,1,1),schedule=None,catchup=False,max_active_runs=1,tags=['energy','full-demo']) as full:
    tasks=[PythonOperator(task_id=x,python_callable=run,op_args=[x],execution_timeout=timedelta(hours=3)) for x in ['register','batch','replay','wait_live','gold','ml']]
    for a,b in zip(tasks,tasks[1:]): a >> b
