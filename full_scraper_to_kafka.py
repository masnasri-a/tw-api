import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import time
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

keyword = '(polisi OR polri OR polda OR polres OR polsek) (Jakarta OR Surabaya OR Bandung OR Medan OR Semarang OR Makassar OR Palembang OR Denpasar OR Yogyakarta OR Aceh OR Bekasi OR Tangerang OR Depok OR Bogor OR Batam OR Pekanbaru OR Balikpapan OR Samarinda OR Malang OR Surakarta OR jabar OR "Jawa Barat" OR jateng OR "Jawa Tengah" OR jatim OR "Jawa Timur" OR Sumatera OR Sulawesi OR Kalimantan OR Papua) lang:ID -is:retweet'

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC_RESULTS = os.getenv("KAFKA_TOPIC_RESULTS")

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8')
)


BEARER_TOKEN = os.getenv("TWITTER_BEARER_TOKEN")
max_results = int(os.getenv("TWITTER_MAX_RESULTS")) 
url = "https://api.twitter.com/2/tweets/search/recent"
headers = {
        "Authorization": f"Bearer {BEARER_TOKEN}",
        "User-Agent": "v2RecentSearchPython"
    }

# Getting posts
params = {
    "query": keyword,
    "max_results": max_results,
    "tweet.fields": "attachments,author_id,context_annotations,created_at,entities,geo,id,in_reply_to_user_id,lang,possibly_sensitive,public_metrics,referenced_tweets,text,withheld",
    "expansions": "author_id,attachments.media_keys,geo.place_id",
    "user.fields": "id,name,username,created_at,description,public_metrics,verified,location",
    "place.fields": "full_name,id,country,country_code,geo,name,place_type",
    "media.fields": "media_key,type,url,duration_ms,height,width,preview_image_url,public_metrics,alt_text,variants"
}

response = requests.get(url, headers=headers, params=params)

if response.status_code != 200:
    raise Exception(f"Request returned an error: {response.status_code} {response.text}")

print("✓ Data fetched from Twitter API")
result_json = response.json()

## Parsing tweets

extracted_tweets = []

# Ambil tweets dari data
tweets = result_json.get('data', [])
includes = result_json.get('includes', {})

# Buat mapping untuk users, places, media
users_map = {user['id']: user for user in includes.get('users', [])}
places_map = {place['id']: place for place in includes.get('places', [])}
media_map = {media['media_key']: media for media in includes.get('media', [])}

for tweet in tweets:
    print("Processing tweet ID:", tweet.get('id'))
    # Data tweet utama
    tweet_data = {
        'id': tweet.get('id'),
        'text': tweet.get('text'),
        'created_at': tweet.get('created_at'),
        'lang': tweet.get('lang'),
        'possibly_sensitive': tweet.get('possibly_sensitive', False),
        
        # Metrics
        'metrics':tweet.get('public_metrics', {}),
        
        # Author info
        'author': {},
        
        # Location info
        'location': {},
        
        # Entities (hashtags, mentions, urls)
        'entities': {
            'hashtags': [],
            'mentions': [],
            'urls': []
        },
        
        # Context annotations
        'context_annotations': tweet.get('context_annotations', []),
        
        # Referenced tweets
        'referenced_tweets': tweet.get('referenced_tweets', [])
    }

    # Ambil info author
    author_id = tweet.get('author_id')
    if author_id and author_id in users_map:
        user = users_map[author_id]
        tweet_data['author'] = user

    # Ambil info geo/place
    if tweet.get('geo') and tweet['geo'].get('place_id'):
        place_id = tweet['geo']['place_id']
        if place_id in places_map:
            place = places_map[place_id]
            tweet_data['location'] = {
                'place_id': place.get('id'),
                'name': place.get('name'),
                'full_name': place.get('full_name'),
                'country': place.get('country'),
                'country_code': place.get('country_code'),
                'place_type': place.get('place_type')
            }
            
            # Koordinat jika ada
            if place.get('geo') and place['geo'].get('bbox'):
                bbox = place['geo']['bbox']
                # Ambil titik tengah dari bounding box
                tweet_data['location']['coordinates'] = {
                    'lng': (bbox[0] + bbox[2]) / 2,
                    'lat': (bbox[1] + bbox[3]) / 2
                }

    # Ambil entities
    entities = tweet.get('entities', {})

    # Hashtags
    if entities.get('hashtags'):
        tweet_data['entities']['hashtags'] = [
            {'tag': tag['tag'], 'start': tag['start'], 'end': tag['end']}
            for tag in entities['hashtags']
        ]

    # Mentions
    if entities.get('mentions'):
        tweet_data['entities']['mentions'] = [
            {'username': mention['username'], 'start': mention['start'], 'end': mention['end']}
            for mention in entities['mentions']
        ]

    # URLs
    if entities.get('urls'):
        tweet_data['entities']['urls'] = [
            {'url': url.get('expanded_url', url.get('url')), 'display_url': url.get('display_url')}
            for url in entities['urls']
        ]

    # Media attachments
    if tweet.get('attachments') and tweet['attachments'].get('media_keys'):
        tweet_data['media'] = []
        for media_key in tweet['attachments']['media_keys']:
            if media_key in media_map:
                media = media_map[media_key]
                tweet_data['media'].append({
                    'type': media.get('type'),
                    'url': media.get('url'),
                    'preview_image_url': media.get('preview_image_url'),
                    'width': media.get('width'),
                    'height': media.get('height')
                })

    extracted_tweets.append(tweet_data)
    
for tweet in extracted_tweets:
    try:
        producer.send(KAFKA_TOPIC_RESULTS, key=str(tweet['id']), value=tweet)
        print("✓ Tweet sent to Kafka:", tweet.get('id'))
    except KafkaError as e:
        print(f"Error sending message to Kafka: {e}")
    time.sleep(0.5)