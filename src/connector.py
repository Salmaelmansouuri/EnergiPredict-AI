import os,time,requests

def register():
    url=os.getenv('CONNECT_URL','http://localhost:8083'); cfg={'connector.class':'io.debezium.connector.postgresql.PostgresConnector','database.hostname':'postgres','database.port':'5432','database.user':'energy','database.password':os.environ['POSTGRES_PASSWORD'],'database.dbname':'energy','topic.prefix':'energy','plugin.name':'pgoutput','slot.name':'energy_slot','publication.name':'energy_pub','publication.autocreate.mode':'disabled','table.include.list':'public.readings','snapshot.mode':'initial','key.converter':'org.apache.kafka.connect.json.JsonConverter','key.converter.schemas.enable':'false','value.converter':'org.apache.kafka.connect.json.JsonConverter','value.converter.schemas.enable':'false','tombstones.on.delete':'false','decimal.handling.mode':'double'}
    for _ in range(60):
        try:
            r=requests.put(url+'/connectors/energy-cdc/config',json=cfg,timeout=15); r.raise_for_status(); break
        except requests.RequestException: time.sleep(3)
    else: raise RuntimeError('Kafka Connect unavailable')
    for _ in range(60):
        try:
            s=requests.get(url+'/connectors/energy-cdc/status',timeout=5).json()
            if s.get('connector',{}).get('state')=='RUNNING' and s.get('tasks') and all(t['state']=='RUNNING' for t in s['tasks']): print('CDC RUNNING'); return
        except requests.RequestException: pass
        time.sleep(2)
    raise RuntimeError('Connector task not RUNNING: '+str(s))
if __name__=='__main__': register()
