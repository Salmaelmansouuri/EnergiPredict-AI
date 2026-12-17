import argparse,csv,time,itertools
from src.config import DATA,db

def main():
    from psycopg2.extras import execute_values
    p=argparse.ArgumentParser();p.add_argument('--interval',type=float,default=1);p.add_argument('--max-slots',type=int,default=0);a=p.parse_args()
    with open(DATA/'replay.csv',newline='') as f,db() as conn:
        for i,(ts,rows) in enumerate(itertools.groupby(csv.DictReader(f),key=lambda x:x['event_ts'])):
            if a.max_slots and i>=a.max_slots: break
            values=[(r['event_id'],r['meter_id'],r['event_ts'],float(r['kw']),r['dataset']) for r in rows]
            with conn.cursor() as cur: execute_values(cur,'INSERT INTO readings VALUES %s ON CONFLICT(event_id) DO NOTHING',values)
            conn.commit(); print(f'{ts} | {len(values)} readings replayed');time.sleep(a.interval)
if __name__=='__main__': main()
