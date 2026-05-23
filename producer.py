from confluent_kafka import Producer
import json
import time

p = Producer({'bootstrap.servers': 'localhost:9092'})

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

data = {"timestamp": "now", "msg": "hello"}
p.produce('heartbeats', json.dumps(data).encode('utf-8'), callback=delivery_report)
p.flush()