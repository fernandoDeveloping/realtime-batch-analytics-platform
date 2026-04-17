# 🚀 E-commerce Data Architecture: Lambda & Medallion

Este proyecto implementa una **Arquitectura Lambda** de grado empresarial para una plataforma de e-commerce, integrando flujos de procesamiento en tiempo real (Streaming) y por lotes (Batch). El sistema gestiona desde la navegación del usuario y carritos activos hasta el análisis histórico masivo con Machine Learning.

## 📋 Resumen de la Solución

La arquitectura resuelve el desafío de procesar datos masivos sin sacrificar la velocidad operativa. 
* **Capa Speed (NRT):** Captura eventos en milisegundos usando Kafka y Elasticsearch para visualización inmediata en Kibana.
* **Capa Batch (Histórica):** Procesa archivos legacy y micro-batches mediante Spark y Airflow, aplicando una estructura de **Arquitectura Medallion** (Raw, Clean, Gold) para garantizar la calidad de los datos en PostgreSQL.
* **Analítica Avanzada:** Los datos refinados son consumidos por KNIME para realizar segmentación de clientes mediante el algoritmo K-Means.

---

## 🏗️ Arquitectura del Sistema

### 1. Mapa General (Arquitectura Lambda)
![Arquitectura General](./images/ARQ_General.jpg)

### 2. Zoom: Arquitectura Medallion (Data Lake)
![Arquitectura Medallion](./images/ARQ_Medallion.jpg)

---

## 🛠️ Tecnologías Utilizadas

* **Ingesta:** Python (Faker), Apache Kafka, Zookeeper.
* **Estado Operacional:** MongoDB (Gestión de carritos activos).
* **Procesamiento:** Apache Spark (PySpark), Logstash.
* **Orquestación:** Apache Airflow.
* **Almacenamiento:** Elasticsearch (NoSQL), PostgreSQL (SQL).
* **Visualización & Ciencia de Datos:** Kibana, KNIME Analytics Platform.

---

## 🚀 Instrucciones de Ejecución

### Requisitos Previos
* Docker y Docker Compose instalados.
* Python 3.8+ y entorno virtual (`venv`).

### Paso 1: Levantar la Infraestructura
Desde la raíz del proyecto, ejecuta:
```bash
docker-compose up -d
```
*Espere aproximadamente 2 minutos para que todos los servicios (especialmente Kafka y Postgres) se inicialicen correctamente.*

### Paso 2: Configuración Inicial de Airflow
Es necesario instalar Java en el contenedor del scheduler para que Spark funcione correctamente:
```bash
docker exec -it ecommerce_airflow_scheduler bash -c "pip install pyspark==3.4.1 && python /opt/airflow/dags/spark_etl.py"
```
```bash
docker exec -u 0 ecommerce_airflow_scheduler bash -c "mkdir -p /usr/share/man/man1 && apt-get update && apt-get install -y default-jre"
```

### Paso 3: Ejecución del Simulador (Producer)
En una terminal local con las dependencias instaladas (`pip install kafka-python pymongo faker pandas`):
```bash
python producer.py
```
*Este script enviará eventos a Kafka, gestionará carritos en MongoDB y generará micro-batches CSV cada 20 compras en `./data_lake/raw/`*.

### Paso 4: Orquestación Batch (Airflow)
1. Acceda a `http://localhost:8081` (Usuario/Pass: `admin`).
2. Active y ejecute el DAG `ecommerce_pipeline_empresarial_final`.
3. El DAG realizará la limpieza, ejecutará el ETL de Spark y generará los reportes en la zona GOLD.

### Paso 5: Analítica en KNIME
* Conecte su nodo **PostgreSQL Connector** a `localhost:5432`.
* Use las credenciales `airflow` / `airflow`.
* Ejecute el flujo de Machine Learning sobre la tabla `historico_ventas` o `nuevas_ventas_app`.

---

## 📊 Estructura del Data Lake (Medallion)

1. **RAW:** Archivos CSV originales e incrementales sin procesar.
2. **CLEAN:** Datos sin valores nulos y con filtros de integridad (precios positivos).
3. **GOLD:** Tablas finales agregadas por categoría de producto e ingresos, listas para BI.

---

## 👤 Autor
* **Fernando Rodríguez** - *Ingeniería de Datos*

---
*Este proyecto fue desarrollado como parte del Taller Final de Ingeniería de Datos 2026.*