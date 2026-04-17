import pandas as pd
import os

# Ruta de tu archivo de Kaggle original (ajusta si el nombre es diferente)
ARCHIVO_ORIGEN = './Historia/olist_orders_dataset.csv'
# Carpeta destino que está conectada a Airflow en Docker
CARPETA_DESTINO = './data_lake'

print("🔪 Iniciando corte del dataset histórico (Buscando el mes más ocupado: Mayo 2018)...")

try:
    df = pd.read_csv(ARCHIVO_ORIGEN)
except FileNotFoundError:
    print(f"❌ Error: No encuentro el archivo {ARCHIVO_ORIGEN}.")
    exit()

df['order_purchase_timestamp'] = pd.to_datetime(df['order_purchase_timestamp'])
df['fecha_corta'] = df['order_purchase_timestamp'].dt.strftime('%Y-%m-%d')

# ¡EL TRUCO! Filtramos solo el mes de Mayo de 2018
df_pico_ventas = df[df['fecha_corta'].str.startswith('2018-05')]

grupos = df_pico_ventas.groupby('fecha_corta')
contador = 0

for fecha, datos_dia in grupos:
    if contador >= 10: # Sacaremos 10 días fuertes
        break
    
    nombre_archivo = f"{CARPETA_DESTINO}/pedidos_{fecha}.csv"
    datos_dia.drop(columns=['fecha_corta']).to_csv(nombre_archivo, index=False)
    print(f"✅ Archivo creado: {nombre_archivo} ({len(datos_dia)} pedidos)")
    contador += 1

print("\n🎉 ¡Data Lake poblado con éxito con datos masivos!")