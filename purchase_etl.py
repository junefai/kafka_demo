from kafka import KafkaProducer
import pandas as pd
import json
import time
import random


data=pd.read_csv("/home/june/Documents/kafka_demo/sales.csv")
print(data)
producer=KafkaProducer(bootstrap_servers="localhost:9092",value_serializer=lambda v: json.dumps(v).encode('utf-8'))
for index,row in data.iterrows():
 message=row.to_dict()
 print(message)
 producer.send("sale",value=(message))
 producer.flush(timeout=0.5)
 time.sleep(random.uniform(0.5,1))
 print("sent")
