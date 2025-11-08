import json
from kafka import KafkaConsumer
from elasticsearch import Elasticsearch
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST")
ELASTICSEARCH_INDEX = os.getenv("ELASTICSEARCH_INDEX")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC_ANNOTATED = os.getenv("KAFKA_TOPIC_ANNOTATED")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP_INGEST")

es = Elasticsearch([ELASTICSEARCH_HOST])

consumer = KafkaConsumer(
    KAFKA_TOPIC_ANNOTATED,
    bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=KAFKA_CONSUMER_GROUP,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None
)   

for message in consumer:
    tweet:dict = message.value
    original = tweet.get("original", {})
    original['annotation'] = tweet.get("annotation", {})
    tweet_id = original.get('id')
    print(f"Indexing tweet ID: {tweet_id}")
    # Gabungkan annotation ke original tweet
    # print(original)
    # print("="*80)
    
    
    # # Index ke Elasticsearch
    res = es.index(index=ELASTICSEARCH_INDEX, id=tweet_id, document=original)
    print(f"✓ Tweet {tweet_id} diindeks ke Elasticsearch dengan result: {res['result']}")
    # print("="*80)