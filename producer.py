import time
import json
import requests
from kafka import KafkaProducer

# --- CONFIGURATION ---
# On change pour Binance (plus fiable)
API_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
TOPIC_NAME = "crypto-prices"

# --- CONNEXION KAFKA ---
try:
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        # On force une version API compatible si besoin
        api_version=(0, 10, 1)
    )
    print("🚀 Démarrage du Producer (Source: Binance)...")
except Exception as e:
    print(f"❌ Erreur critique Kafka : {e}")
    exit()

# --- BOUCLE PRINCIPALE ---
while True:
    try:
        # 1. Appel API
        response = requests.get(API_URL, timeout=10) # Timeout pour ne pas bloquer indéfiniment
        
        if response.status_code == 200:
            # Binance renvoie : {"symbol": "BTCUSDT", "price": "97500.00"}
            data = response.json()
            
            # 2. Formatage du message
            message = {
                'id': 'bitcoin',
                'priceUsd': float(data['price']), # Conversion string -> float
                'timestamp': int(time.time())
            }
            
            # 3. Envoi Kafka
            producer.send(TOPIC_NAME, value=message)
            print(f"✅ Bitcoin : {message['priceUsd']} $")
            
        else:
            print(f"⚠️ Erreur API : {response.status_code}")

    except requests.exceptions.ConnectionError:
        print("❌ Erreur de connexion Internet (DNS/Réseau)")
    except Exception as e:
        print(f"❌ Erreur : {e}")

    # Pause de 2 secondes (Binance autorise des appels plus fréquents)
    time.sleep(2)