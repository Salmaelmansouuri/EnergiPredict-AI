"""Internal orchestrator API. A single worker serializes Spark jobs."""
import os,hmac,subprocess,threading,sys
from fastapi import FastAPI,Header,HTTPException
app=FastAPI(title='EnergiPredict orchestration');lock=threading.Lock()
JOBS={'register':['src.connector'],'batch':['src.pipeline','batch'],'gold':['src.pipeline','gold'],'ml':['src.model'],'replay':['src.replay','--max-slots','8','--interval','0.5'],'wait_live':['src.wait_live']}
@app.get('/health')
def health():return {'status':'ready'}
@app.post('/jobs/{name}')
def job(name:str,x_token:str=Header(default='')):
    if not hmac.compare_digest(x_token,os.environ['ORCHESTRATOR_TOKEN']):raise HTTPException(403)
    if name not in JOBS:raise HTTPException(404)
    with lock:
        r=subprocess.run([sys.executable,'-m',*JOBS[name]],capture_output=True,text=True,timeout=7200)
        if r.returncode:raise HTTPException(500,detail=(r.stdout+'\n'+r.stderr)[-12000:])
        return {'job':name,'status':'success','log':r.stdout[-12000:]}
