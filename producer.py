import boto3
import json
import random
import time
from datetime import datetime

client = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'payments-stream'
MERCHANTS = ['Amazon', 'Netflix', 'Uber', 'Starbucks', 'Apple', 'Unknown Merchant']
COUNTRIES = ['US', 'UK', 'CA', 'AU', 'NG', 'RU', 'CN']
USERS = [f'user_{i}' for i in range(1, 20)]

def generate_payment():
    amount = round(random.uniform(1.00, 500.00), 2)
    country = random.choice(COUNTRIES)
    merchant = random.choice(MERCHANTS)
    is_suspicious = amount > 400 or country in ['NG', 'RU', 'CN']
    return {"event_type":"payment","event_id":f"evt_{random.randint(100000,999999)}","user_id":random.choice(USERS),"amount":amount,"currency":"USD","merchant":merchant,"country":country,"timestamp":datetime.utcnow().isoformat(),"is_suspicious":is_suspicious}

print(f"🚀 Starting producer — sending to: {STREAM_NAME}\nPress Ctrl+C to stop\n")
count=0
while True:
    payment=generate_payment()
    response=client.put_record(StreamName=STREAM_NAME,Data=json.dumps(payment),PartitionKey=payment['user_id'])
    count+=1
    flag="🚨 SUSPICIOUS" if payment['is_suspicious'] else "✅ normal"
    print(f"Event {count:03d} | {flag} | ${payment['amount']:>7.2f} | {payment['merchant']:<20} | {payment['country']} | Shard: {response['ShardId']}")
    time.sleep(1)
