from kafka import KafkaProducer
from pymongo import MongoClient
from faker import Faker
import pandas as pd
import json
import time
import random
from datetime import datetime
import os

# ==============================
# CONFIGURACIÓN
# ==============================

fake = Faker('es_ES')

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'ecommerce_events'

mongo_client = MongoClient('mongodb://localhost:27017/')
db = mongo_client['ecommerce_live']
coleccion_carritos = db['carritos_activos']

ACCIONES = ['view_item', 'add_to_cart', 'remove_from_cart', 'purchase']
CATEGORIAS = ['Electrónica', 'Ropa', 'Hogar', 'Deportes', 'Juguetes']
PLATAFORMAS = ['Web', 'Mobile App', 'Tablet']

# ==============================
# DATA LAKE (MICRO-BATCHING)
# ==============================

buffer_ventas_nuevas = []
LIMITE_LOTE = 20

# Crear carpeta si no existe
os.makedirs("./data_lake/raw", exist_ok=True)

print("🚀 Pipeline E-commerce iniciado")
print("Kafka + MongoDB + Data Lake (CSV)")
print("Ctrl+C para detener\n")

# ==============================
# LOOP PRINCIPAL
# ==============================

try:
    while True:
        # ==============================
        # 1. GENERAR EVENTO
        # ==============================
        accion = random.choices(
            ACCIONES,
            weights=[0.5, 0.3, 0.05, 0.15]
        )[0]

        evento = {
            "event_id": fake.uuid4(),
            "timestamp": time.time(),
            "user_id": random.randint(1000, 9999),
            "user_name": fake.name(),
            "action": accion,
            "item_category": random.choice(CATEGORIAS),
            "price": round(random.uniform(10.0, 500.0), 2) if random.random() > 0.2 else 0.0,
            "platform": random.choice(PLATAFORMAS)
        }

        # ==============================
        # 2. ENVIAR A KAFKA
        # ==============================
        producer.send(TOPIC_NAME, value=evento)

        # ==============================
        # 3. ESTADO EN MONGODB
        # ==============================
        if accion == "add_to_cart":
            coleccion_carritos.update_one(
                {"user_id": evento["user_id"]},
                {
                    "$set": {
                        "estado": "comprando",
                        "ultimo_item": evento["item_category"],
                        "ultima_actualizacion": evento["timestamp"]
                    }
                },
                upsert=True
            )
            print(f"🛒 {evento['user_name']} agregó al carrito ({evento['item_category']})")

        elif accion in ["purchase", "remove_from_cart"]:
            coleccion_carritos.delete_one({"user_id": evento["user_id"]})
            print(f"✅ {evento['user_name']} cerró carrito ({accion})")

        else:
            print(f"👀 {evento['user_name']} navegando")

        # ==============================
        # 4. DATA LAKE (MICRO-BATCH)
        # ==============================
        if accion == "purchase":
            buffer_ventas_nuevas.append(evento)

            print(f"💰 Compra registrada ({len(buffer_ventas_nuevas)}/{LIMITE_LOTE})")

            if len(buffer_ventas_nuevas) >= LIMITE_LOTE:
                df = pd.DataFrame(buffer_ventas_nuevas)

                timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
                archivo_destino = f"./data_lake/raw/app_ventas_{timestamp_str}.csv"

                df.to_csv(archivo_destino, index=False)

                print("\n📦 LOTE COMPLETADO")
                print(f"Archivo guardado: {archivo_destino}\n")

                buffer_ventas_nuevas.clear()

        # ==============================
        # CONTROL DE VELOCIDAD
        # ==============================
        time.sleep(random.uniform(0.5, 1.5))

# ==============================
# CIERRE LIMPIO
# ==============================
except KeyboardInterrupt:
    print("\n🛑 Simulación detenida por el usuario")

    # Guardar lo que quede en buffer (MUY IMPORTANTE)
    if buffer_ventas_nuevas:
        df = pd.DataFrame(buffer_ventas_nuevas)
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        archivo_destino = f"./data_lake/raw/app_ventas_final_{timestamp_str}.csv"
        df.to_csv(archivo_destino, index=False)
        print(f"📦 Último lote guardado: {archivo_destino}")

finally:
    producer.close()
    mongo_client.close()