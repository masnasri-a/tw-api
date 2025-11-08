import time
from kafka import KafkaConsumer, KafkaProducer
import json
from groq import Groq
import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_MODEL = os.getenv("GROQ_MODEL")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC_RESULTS = os.getenv("KAFKA_TOPIC_RESULTS")
KAFKA_TOPIC_ANNOTATED = os.getenv("KAFKA_TOPIC_ANNOTATED")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP_ANNOTATION")

groq = Groq(api_key=GROQ_API_KEY)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8')
)

consumer = KafkaConsumer(
    KAFKA_TOPIC_RESULTS,
    bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=KAFKA_CONSUMER_GROUP,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None
)

system_prompt = """
Analisis teks dalam Bahasa Indonesia. Tugasmu adalah menghasilkan analisis lokasi, sentimen, dan emosi dari teks.

1. Deteksi nama provinsi di Indonesia dari teks dan kembalikan hanya nama provinsinya sesuai daftar berikut:
[
  { "KODE_PROV": "11", "PROVINSI": "Aceh" },
  { "KODE_PROV": "12", "PROVINSI": "Sumatera Utara" },
  { "KODE_PROV": "13", "PROVINSI": "Sumatera Barat" },
  { "KODE_PROV": "14", "PROVINSI": "Riau" },
  { "KODE_PROV": "15", "PROVINSI": "Jambi" },
  { "KODE_PROV": "16", "PROVINSI": "Sumatera Selatan" },
  { "KODE_PROV": "17", "PROVINSI": "Bengkulu" },
  { "KODE_PROV": "18", "PROVINSI": "Lampung" },
  { "KODE_PROV": "19", "PROVINSI": "Kepulauan Bangka Belitung" },
  { "KODE_PROV": "21", "PROVINSI": "Kepulauan Riau" },
  { "KODE_PROV": "31", "PROVINSI": "DKI Jakarta" },
  { "KODE_PROV": "32", "PROVINSI": "Jawa Barat" },
  { "KODE_PROV": "33", "PROVINSI": "Jawa Tengah" },
  { "KODE_PROV": "34", "PROVINSI": "Daerah Istimewa Yogyakarta" },
  { "KODE_PROV": "35", "PROVINSI": "Jawa Timur" },
  { "KODE_PROV": "36", "PROVINSI": "Banten" },
  { "KODE_PROV": "51", "PROVINSI": "Bali" },
  { "KODE_PROV": "52", "PROVINSI": "Nusa Tenggara Barat" },
  { "KODE_PROV": "53", "PROVINSI": "Nusa Tenggara Timur" },
  { "KODE_PROV": "61", "PROVINSI": "Kalimantan Barat" },
  { "KODE_PROV": "62", "PROVINSI": "Kalimantan Tengah" },
  { "KODE_PROV": "63", "PROVINSI": "Kalimantan Selatan" },
  { "KODE_PROV": "64", "PROVINSI": "Kalimantan Timur" },
  { "KODE_PROV": "65", "PROVINSI": "Kalimantan Utara" },
  { "KODE_PROV": "71", "PROVINSI": "Sulawesi Utara" },
  { "KODE_PROV": "72", "PROVINSI": "Sulawesi Tengah" },
  { "KODE_PROV": "73", "PROVINSI": "Sulawesi Selatan" },
  { "KODE_PROV": "74", "PROVINSI": "Sulawesi Tenggara" },
  { "KODE_PROV": "75", "PROVINSI": "Gorontalo" },
  { "KODE_PROV": "76", "PROVINSI": "Sulawesi Barat" },
  { "KODE_PROV": "81", "PROVINSI": "Maluku" },
  { "KODE_PROV": "82", "PROVINSI": "Maluku Utara" },
  { "KODE_PROV": "91", "PROVINSI": "Papua" },
  { "KODE_PROV": "92", "PROVINSI": "Papua Barat" }
]
Jika tidak ada provinsi yang terdeteksi, isi "location": null dan "location_id": null.

2. Tentukan sentimen dari teks: positif, netral, atau negatif.

3. Tentukan emosi utama dari teks: senang, sedih, marah, takut, terkejut, jijik, cinta, syukur, penyesalan, bingung, bangga, harapan, kecewa, atau netral.

Hasilkan hanya JSON dengan format berikut (tanpa penjelasan tambahan):
{
  "location": "PROVINSI",
  "location_id": "KODE_PROV",
  "sentiment": "positif|netral|negatif",
  "emotion": "senang|sedih|marah|takut|terkejut|jijik|cinta|syukur|penyesalan|bingung|bangga|harapan|kecewa|netral"
}
"""

for message in consumer:
    tweet:dict = message.value
    tweet_text = tweet.get("text", "")

    response = groq.chat.completions.create(
        model=GROQ_MODEL,
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": f'text : "{tweet_text}"'}
        ],
        temperature=1,
            max_completion_tokens=8192,
            top_p=1,
            reasoning_effort="medium",
            stream=False,
            response_format={"type": "json_object"}
    )
    # Perbaikan: Menggunakan .content bukan ['content']
    annotation_text = response.choices[0].message.content
    
    # Parse JSON response dari Groq
    try:
        annotation_json = json.loads(annotation_text)
    except json.JSONDecodeError as e:
        print(f"⚠️ Error parsing JSON from Groq: {e}")
        print(f"Raw response: {annotation_text}")
        # Set default values jika parsing gagal
        annotation_json = {
            "location": None,
            "location_id": None,
            "sentiment": "netral",
            "emotion": "netral"
        }
    
    # Tambahkan annotation ke tweet
    tweet['annotation'] = annotation_json
    
    print("✅ Annotated tweet:")
    print(f"   ID: {tweet.get('id')}")
    print(f"   Text: {tweet_text[:100]}...")
    print(f"   Location: {annotation_json.get('location')}")
    print(f"   Location ID: {annotation_json.get('location_id')}")
    print(f"   Sentiment: {annotation_json.get('sentiment')}")
    print(f"   Emotion: {annotation_json.get('emotion')}")
    print("=" * 80)
    
    # Send hasil annotation ke topic baru
    annotated_tweet = {
        "original": tweet, 
        "annotation": annotation_json,
        "processed_at": time.strftime("%Y-%m-%d %H:%M:%S")
    }
    
    
    producer.send(KAFKA_TOPIC_ANNOTATED, key=message.key, value=annotated_tweet)
    
    time.sleep(1)  # to avoid rate limit