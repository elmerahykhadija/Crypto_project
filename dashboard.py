import streamlit as st
import pandas as pd
import psycopg2
import time

# --- CONFIGURATION DE LA PAGE ---
st.set_page_config(
    page_title="Crypto Dashboard",
    page_icon="📈",
    layout="wide"
)

# --- FONCTION POUR LIRE LA BDD ---
def get_data():
    conn = psycopg2.connect(
        host="localhost",
        database="crypto_db",
        user="user",
        password="password",
        port="5432"
    )
    # On récupère les 100 dernières moyennes calculées par Spark
    query = "SELECT window_end, average_price FROM bitcoin_avg ORDER BY window_end DESC LIMIT 100"
    df = pd.read_sql(query, conn)
    conn.close()
    
    # Trier par temps croissant pour le graphique
    df = df.sort_values(by="window_end")
    return df

# --- INTERFACE GRAPHIQUE ---
st.title("💰 Bitcoin Real-Time Monitor")
st.markdown("Ce dashboard lit les données traitées par **Spark Streaming** et stockées dans **PostgreSQL**.")

# Espace réservé pour les indicateurs (KPI)
placeholder = st.empty()

# --- BOUCLE DE RAFRAICHISSEMENT ---
# Streamlit relance le script, mais on peut faire une boucle infinie à l'intérieur d'un élément
while True:
    try:
        df = get_data()
        
        if not df.empty:
            last_price = df.iloc[-1]['average_price']
            last_time = df.iloc[-1]['window_end']
            
            with placeholder.container():
                # KPI : Prix Actuel
                st.metric(label="Prix Moyen (BTC/USD)", value=f"{last_price:,.2f} $")
                
                # Graphique
                st.line_chart(df, x="window_end", y="average_price")
                
                st.caption(f"Dernière mise à jour : {last_time}")
                
        # Pause de 2 secondes avant de recharger
        time.sleep(2)
        
    except Exception as e:
        st.error(f"Erreur de lecture BDD : {e}")
        time.sleep(5)