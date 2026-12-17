import datetime as dt,unittest,csv,tempfile
from pathlib import Path
from src.data import event,synthetic,uci_rows
class DataTests(unittest.TestCase):
    def test_stable_event(self):
        t=dt.datetime(2026,1,1);self.assertEqual(event('MT001',t,1,'uci')['event_id'],event('MT001',t,2,'uci')['event_id']);self.assertNotEqual(event('MT002',t,1,'uci')['event_id'],event('MT001',t,1,'uci')['event_id'])
    def test_sample_counts_and_split(self):
        rows=list(synthetic(days=2,meters=3));self.assertEqual(len(rows),864);self.assertEqual(sum(replay for replay,_ in rows),288);self.assertEqual(len({r['event_id'] for _,r in rows}),864);self.assertTrue(all(r['kw']>=0 for _,r in rows))
    def test_deterministic(self):self.assertEqual(list(synthetic(1,1)),list(synthetic(1,1)))
    def test_uci_parser(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'uci.txt';p.write_text('"";"MT_001";"MT_002"\n2013-12-31 23:45:00;1,2;2,3\n2014-01-01 00:00:00;3,4;4,5\n');r=list(uci_rows(p,'2013-12-31','2014-01-01','2014-01-02',1));self.assertEqual([x[0] for x in r],[False,True]);self.assertEqual([x[1]['kw'] for x in r],[1.2,3.4]);self.assertEqual(r[0][1]['meter_id'],'MT001')
if __name__=='__main__':unittest.main()
