"""Publisher simulator: writes JSON lines to sim_input.jsonl to simulate Pub/Sub messages.
In GCP replace this with a script that publishes to Pub/Sub topic using google-cloud-pubsub.
"""
import json
import random
import time
import os

OUTFILE = 'sim_input.jsonl'

products = ["A12","B33","C99","Z01"]
regions = ["Lagos","Abuja","Kano","PortHarcourt"]

def generate_event():
    return {
        "transaction_id": str(random.randint(100000,999999)),
        "user_id": f"user_{random.randint(1,500)}",
        "product_id": random.choice(products),
        "region": random.choice(regions),
        "amount": round(random.uniform(5.0,500.0),2),
        "timestamp": time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    }

def append_event(ev):
    with open(OUTFILE,'a', encoding='utf-8') as f:
        f.write(json.dumps(ev) + '\n')

if __name__ == '__main__':
    # seed file
    if os.path.exists(OUTFILE):
        os.remove(OUTFILE)
    for _ in range(20):
        ev = generate_event()
        append_event(ev)
        print('Wrote', ev)
        time.sleep(0.25)
    print('Wrote 20 sample events to', OUTFILE)
