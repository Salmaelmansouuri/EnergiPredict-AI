"""Deterministic demo dataset and streaming conversion of UCI wide CSV."""
import argparse,csv,datetime as dt,math,random,hashlib,urllib.request,zipfile,shutil,json
from itertools import islice
from src.config import DATA
FIELDS=['event_id','meter_id','event_ts','kw','dataset']
UCI='https://archive.ics.uci.edu/static/public/321/electricityloaddiagrams20112014.zip'

def event(meter,ts,kw,dataset):
    stamp=ts.isoformat(sep=' ',timespec='seconds')
    return dict(event_id=hashlib.sha256(f'{dataset}|{meter}|{stamp}'.encode()).hexdigest(),meter_id=meter,event_ts=stamp,kw=round(kw,4),dataset=dataset)

def synthetic(days=45,meters=12,seed=42):
    rng=random.Random(seed); start=dt.datetime(2026,1,1)
    for i in range((days+1)*96):
        ts=start+dt.timedelta(minutes=15*i); h=ts.hour+ts.minute/60
        for m in range(meters):
            base=1.5+.22*m; evening=2.5*math.exp(-((h-19)/3)**2); morning=1.1*math.exp(-((h-8)/2.7)**2)
            val=max(.03,base+evening+morning+(.35 if ts.weekday()<5 else -.15)+rng.gauss(0,.2))
            yield i>=days*96,event(f'MT{m+1:03}',ts,val,'synthetic')

def uci_rows(file,start,split,end,meters):
    with open(file,encoding='utf-8-sig',newline='') as f:
        r=csv.reader(f,delimiter=';'); header=next(r)
        for line in r:
            ts=dt.datetime.fromisoformat(line[0].strip()); date=ts.date().isoformat()
            if date<start: continue
            if date>=end: break
            for m,v in zip(header[1:meters+1] if meters else header[1:],line[1:]):
                yield date>=split,event(m.strip().replace('_',''),ts,float(v.replace(',','.')),'uci')

def write(rows):
    counts=[0,0]
    with open(DATA/'historical.csv','w',newline='',encoding='utf-8') as a,open(DATA/'replay.csv','w',newline='',encoding='utf-8') as b:
        writers=[csv.DictWriter(x,fieldnames=FIELDS) for x in (a,b)]
        for w in writers: w.writeheader()
        for replay,row in rows:
            writers[int(replay)].writerow(row); counts[int(replay)]+=1
    if not all(counts): raise ValueError(f'Empty partition: {counts}')
    (DATA/'manifest.json').write_text(json.dumps({'historical':counts[0],'replay':counts[1]},indent=2))
    print('historical/replay:',counts)
    return counts

def download():
    dest=DATA/'LD2011_2014.txt'
    if not dest.exists():
        z=DATA/'uci.zip'; urllib.request.urlretrieve(UCI,z)
        with zipfile.ZipFile(z) as f:
            member=next(x for x in f.namelist() if x.split('/')[-1]=='LD2011_2014.txt')
            with f.open(member) as src,open(dest,'wb') as dst: shutil.copyfileobj(src,dst)
    return dest

def main():
    p=argparse.ArgumentParser(); p.add_argument('--mode',choices=['synthetic','uci'],default='synthetic'); p.add_argument('--days',type=int,default=45); p.add_argument('--meters',type=int,default=12); p.add_argument('--start',default='2013-11-01'); p.add_argument('--split',default='2014-01-01'); p.add_argument('--end',default='2014-01-03'); p.add_argument('--file'); a=p.parse_args()
    if a.mode=='synthetic': write(synthetic(a.days,a.meters))
    else: write(uci_rows(a.file or download(),a.start,a.split,a.end,a.meters))
if __name__=='__main__': main()
