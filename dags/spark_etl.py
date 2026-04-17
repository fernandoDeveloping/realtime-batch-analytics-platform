import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

print("🚀 Iniciando Proceso Batch ETL con PySpark...")

spark = SparkSession.builder \
    .appName("Ecommerce_Batch_ETL") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ==============================
# CONFIG POSTGRESQL
# ==============================
db_url = "jdbc:postgresql://postgres:5432/airflow"
properties = {
    "user": "airflow",
    "password": "airflow",
    "driver": "org.postgresql.Driver"
}

# ==============================
# RUTAS DATA LAKE
# ==============================
RUTA_CLEAN = "/opt/airflow/data_lake/clean/"

# ==========================================
# FASE 1: HISTÓRICO (OPCIONAL / PROTEGIDO)
# ==========================================
print("📂 Fase 1: Procesando histórico (si existe)...")

try:
    df_orders = spark.read.csv(
        "/opt/airflow/data_lake/raw/pedidos_*.csv",
        header=True,
        inferSchema=True
    )

    df_items = spark.read.csv(
        "/opt/airflow/data_lake/raw/olist_order_items_dataset.csv",
        header=True,
        inferSchema=True
    )

    df_orders_clean = df_orders.filter(
        col("order_status") == "delivered"
    ).na.drop(subset=["order_delivered_customer_date"])

    df_final = df_orders_clean.join(df_items, on="order_id", how="inner")

    df_final.write.jdbc(
        url=db_url,
        table="historico_ventas",
        mode="overwrite",
        properties=properties
    )

    print("✅ Fase 1 completada.")

except Exception as e:
    print("⚠️ Histórico no disponible o ya migrado. Continuando...")

# ==========================================
# FASE 2: VENTAS NUEVAS (APP)
# ==========================================
print("📂 Fase 2: Procesando ventas nuevas...")

try:
    df_nuevos = spark.read.csv(
        f"{RUTA_CLEAN}app_ventas_*.csv",
        header=True,
        inferSchema=True
    )

    # Validación segura de esquema
    required_cols = ["user_id", "item_category", "price", "timestamp"]
    missing_cols = [c for c in required_cols if c not in df_nuevos.columns]

    if missing_cols:
        raise ValueError(f"❌ Columnas faltantes: {missing_cols}")

    # Limpieza mínima segura
    df_nuevos_clean = df_nuevos.dropna()

    df_nuevos_clean = df_nuevos_clean.select(
        "user_id",
        "item_category",
        "price",
        "timestamp"
    )

    total_nuevos = df_nuevos_clean.count()
    print(f"📥 {total_nuevos} compras nuevas encontradas.")

    df_nuevos_clean.write.jdbc(
        url=db_url,
        table="nuevas_ventas_app",
        mode="overwrite",
        properties=properties
    )

    print("✅ Fase 2 completada: datos cargados en PostgreSQL.")

except Exception as e:
    print(f"⏳ No hay ventas nuevas aún o error controlado: {str(e)}")

# ==========================================
# FINAL
# ==========================================
print("🎉 ETL FINALIZADO. Listo para KNIME.")
spark.stop()