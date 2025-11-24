# 🪙 CryptoStream: Real-Time Bitcoin Data Engineering Pipeline

## 📖 Description
Projet End-to-End de Data Engineering visant à ingérer, traiter et visualiser le prix du Bitcoin en temps réel. L'architecture utilise **Apache Kafka** pour le streaming, **Spark Structured Streaming** pour le traitement distribué et **PostgreSQL** pour le stockage, le tout conteneurisé via **Docker**.

## 🏗️ Architecture
**API Binance** ➡️ **Python Producer** ➡️ **Kafka** ➡️ **Spark Streaming** (Agrégation) ➡️ **PostgreSQL** ➡️ **Streamlit Dashboard**

## 🛠️ Technologies
* **Ingestion :** Python, Kafka (Producer), API REST
* **Processing :** Apache Spark Structured Streaming (PySpark), Window Functions
* **Storage :** PostgreSQL, Docker Containers
* **Visualization :** Streamlit, Pandas

## 🚀 Comment lancer le projet
1. Lancer l'infrastructure : `docker-compose up -d`
2. Lancer le producer : `python producer.py`
3. Lancer le processeur Spark : `python spark_processor.py`
4. Lancer le dashboard : `streamlit run dashboard.py`