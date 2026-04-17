from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import os
import pandas as pd

# ==========================================
# CONFIG
# ==========================================
default_args = {
    'owner': 'Fernando Rodríguez',
    'depends_on_past': False,
    'retries': 0,
}

RUTA_RAW = "/opt/airflow/data_lake/raw/"
RUTA_CLEAN = "/opt/airflow/data_lake/clean/"
RUTA_GOLD = "/opt/airflow/data_lake/gold/"

# ==========================================
# FUNCIONES
# ==========================================

def validar_data_lake():
    if not os.path.exists(RUTA_RAW):
        raise ValueError("❌ RAW no existe")

    archivos = [f for f in os.listdir(RUTA_RAW) if f.endswith(".csv")]

    if not archivos:
        raise ValueError("❌ RAW vacío")

    print(f"✅ RAW OK: {len(archivos)} archivos")


def limpieza_basica():
    os.makedirs(RUTA_CLEAN, exist_ok=True)

    archivos = [f for f in os.listdir(RUTA_RAW) if f.endswith(".csv")]

    for archivo in archivos:
        df = pd.read_csv(os.path.join(RUTA_RAW, archivo))

        df.dropna(inplace=True)

        if "price" in df.columns:
            df = df[df["price"] >= 0]

        df.to_csv(os.path.join(RUTA_CLEAN, archivo), index=False)

    print("🧹 CLEAN listo")


def data_quality_check():
    print("🔍 DATA QUALITY")

    archivos = [f for f in os.listdir(RUTA_CLEAN) if f.endswith(".csv")]

    if not archivos:
        print("⚠️ No hay datos en CLEAN")
        return

    for archivo in archivos:
        df = pd.read_csv(os.path.join(RUTA_CLEAN, archivo))

        print(f"\n📄 Revisando {archivo}")

        if "price" in df.columns:
            if (df["price"] < 0).any():
                print("❌ precios negativos")
            else:
                print("✅ price OK")
        else:
            print("ℹ️ sin columna price")

        print(f"✔ filas: {len(df)}")


def generar_gold():
    os.makedirs(RUTA_GOLD, exist_ok=True)

    archivos = [f for f in os.listdir(RUTA_CLEAN) if f.endswith(".csv")]

    if not archivos:
        raise ValueError("❌ No CLEAN data")

    df_total = pd.concat([
        pd.read_csv(os.path.join(RUTA_CLEAN, f))
        for f in archivos
    ])

    compras = df_total[df_total.get("action", "") == "purchase"]

    if "price" not in compras.columns:
        print("⚠️ No hay price en compras")
        return

    resumen = compras.groupby("item_category").agg({
        "price": ["sum", "mean", "count"]
    })

    resumen.columns = ["total_ingresos", "precio_promedio", "total_ventas"]
    resumen.reset_index(inplace=True)

    archivo = os.path.join(
        RUTA_GOLD,
        f"reporte_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    )

    resumen.to_csv(archivo, index=False)

    print(f"📊 GOLD generado: {archivo}")


def resumen_final():
    archivos = [f for f in os.listdir(RUTA_GOLD) if f.endswith(".csv")]

    if not archivos:
        print("⚠️ No GOLD")
        return

    ultimo = sorted(archivos)[-1]
    df = pd.read_csv(os.path.join(RUTA_GOLD, ultimo))

    print("\n📈 RESUMEN FINAL")
    print(df)


# ==========================================
# DAG
# ==========================================

with DAG(
    dag_id='ecommerce_pipeline_empresarial_final',
    default_args=default_args,
    description='Pipeline RAW → CLEAN → GOLD + Spark',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['etl', 'ecommerce'],
) as dag:

    validar = PythonOperator(
        task_id='validar_raw',
        python_callable=validar_data_lake
    )

    limpiar = PythonOperator(
        task_id='limpiar_datos',
        python_callable=limpieza_basica
    )

    spark = BashOperator(
        task_id='etl_spark',
        bash_command='python /opt/airflow/dags/spark_etl.py'
    )

    calidad = PythonOperator(
        task_id='data_quality',
        python_callable=data_quality_check
    )

    gold = PythonOperator(
        task_id='generar_gold',
        python_callable=generar_gold
    )

    resumen = PythonOperator(
        task_id='resumen_final',
        python_callable=resumen_final
    )

    notificar = BashOperator(
        task_id='notificar',
        bash_command='echo "📧 Pipeline OK: listo para BI"'
    )

    # flujo
    validar >> limpiar >> spark >> calidad >> gold >> resumen >> notificar