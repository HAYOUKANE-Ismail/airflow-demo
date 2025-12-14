from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

# --- Fonctions ETL ---

# Extract : lit le CSV
def extract():
    df = pd.read_csv("/opt/airflow/dags/input/sample2.csv")
    return df.to_json()  # on convertit en JSON pour Airflow XCom

# Transform : nettoie les données
def transform(ti):
    raw_data = ti.xcom_pull(task_ids="extract_task")
    df = pd.read_json(raw_data)
    
    # Supprimer lignes avec valeurs manquantes
    df = df.dropna()
    
    # Supprimer lignes où age n'est pas un nombre
    df = df[pd.to_numeric(df['age'], errors='coerce').notnull()]
    
    # Supprimer lignes avec email invalide
    df = df[df['email'].str.contains(r'^[^@]+@[^@]+\.[^@]+$', regex=True)]
    
    return df.to_json()


# Load : sauvegarde le CSV nettoyé
def load(ti):
    data = ti.xcom_pull(task_ids="transform_task")  # récupère les données transformées
    df = pd.read_json(data)
    df.to_csv("/opt/airflow/dags/output/clean_data.csv", index=False)

# --- DAG Airflow ---
with DAG(
    "simple_file_etl",
    start_date=datetime(2025, 12, 13),
    schedule_interval=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load
    )

    # Définition de l'ordre d'exécution
    extract_task >> transform_task >> load_task
