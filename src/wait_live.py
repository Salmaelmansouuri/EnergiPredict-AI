"""Wait until the first eight replay slots have reached the serving database."""
import csv,itertools,time
from src.config import DATA,db

def main():
    with open(DATA/'replay.csv',newline='') as f:
        groups=itertools.groupby(csv.DictReader(f),key=lambda x:x['event_ts'])
        ids=[r['event_id'] for _,rows in itertools.islice(groups,8) for r in rows]
    if not ids:raise ValueError('Empty replay')
    for _ in range(120):
        with db() as c,c.cursor() as cur:
            cur.execute('SELECT count(*) FROM live_readings WHERE event_id=ANY(%s)',(ids,));n=cur.fetchone()[0]
        if n==len(ids):print(f'CDC confirmed {n}/{len(ids)}');return
        time.sleep(5)
    raise TimeoutError(f'CDC incomplete: {n}/{len(ids)}. Start live profile and inspect stream logs.')
if __name__=='__main__':main()
