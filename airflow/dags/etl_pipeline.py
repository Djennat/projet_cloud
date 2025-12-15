from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import logging

default_args = {
    'owner': 'bigdata_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'bigdata_etl_pipeline',
    default_args=default_args,
    description='ETL Pipeline for Big Data Processing',
    schedule_interval='@daily',
    catchup=False,
)

def extract_from_minio(**context):
    """Étape 1: Extraction depuis MiniO"""
    hook = S3Hook(aws_conn_id='minio_connection')
    
    # Télécharger le fichier depuis MiniO
    file_name = hook.download_file(
        key='raw_data/large_dataset.csv',
        bucket_name='bigdata-bucket',
        local_path='/tmp/'
    )
    
    # Lire le fichier CSV avec optimisations pour gros fichiers
    df = pd.read_csv(
        file_name,
        chunksize=100000,  # Lecture par morceaux
        low_memory=False
    )
    
    # Combiner les chunks
    full_df = pd.concat(df, ignore_index=True)
    
    # Stocker dans XCom pour les étapes suivantes
    context['ti'].xcom_push(key='raw_data', value=full_df.to_json())
    
    logging.info(f"Données extraites : {len(full_df)} lignes")
    return len(full_df)

def clean_and_transform(**context):
    """Étape 2: Nettoyage et Transformation"""
    # Récupérer les données depuis XCom
    raw_data = context['ti'].xcom_pull(key='raw_data', task_ids='extract_task')
    df = pd.read_json(raw_data)
    
    logging.info(f"Début nettoyage : {len(df)} lignes")
    
    # 1. Gestion des valeurs manquantes
    df.fillna({
        'numeric_column': df['numeric_column'].median(),
        'text_column': 'Unknown',
        'date_column': pd.Timestamp.now()
    }, inplace=True)
    
    # 2. Suppression des doublons
    df.drop_duplicates(inplace=True)
    
    # 3. Détection et marquage des outliers
    for col in df.select_dtypes(include=[np.number]).columns:
        Q1 = df[col].quantile(0.25)
        Q3 = df[col].quantile(0.75)
        IQR = Q3 - Q1
        lower_bound = Q1 - 1.5 * IQR
        upper_bound = Q3 + 1.5 * IQR
        
        df[f'{col}_is_outlier'] = ~df[col].between(lower_bound, upper_bound)
    
    # 4. Normalisation (Min-Max Scaling)
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols:
        if df[col].std() > 0:  # Éviter division par 0
            df[f'{col}_normalized'] = (df[col] - df[col].min()) / (df[col].max() - df[col].min())
    
    # 5. Encodage des variables catégorielles
    categorical_cols = df.select_dtypes(include=['object']).columns
    for col in categorical_cols:
        df = pd.get_dummies(df, columns=[col], prefix=col, drop_first=True)
    
    context['ti'].xcom_push(key='cleaned_data', value=df.to_json())
    logging.info(f"Données nettoyées : {len(df)} lignes, {len(df.columns)} colonnes")
    
    return len(df)

def aggregate_data(**context):
    """Étape 3: Agrégations lourdes"""
    cleaned_data = context['ti'].xcom_pull(key='cleaned_data', task_ids='clean_task')
    df = pd.read_json(cleaned_data)
    
    # Agrégations selon plusieurs dimensions
    aggregations = {
        # Moyenne par catégorie
        'daily_avg': df.groupby('date_column').agg({
            'value_column': ['mean', 'std', 'min', 'max', 'count']
        }).reset_index(),
        
        # Somme cumulée
        'cumulative_sum': df.groupby(['category', pd.Grouper(key='date_column', freq='W')])
                           .agg({'value_column': 'sum'})
                           .groupby(level=0).cumsum()
                           .reset_index(),
        
        # Top N par région
        'top_regions': df.groupby('region_column')
                        .agg({'value_column': 'sum'})
                        .nlargest(10, 'value_column')
                        .reset_index(),
        
        # Tendances temporelles
        'moving_average': df.set_index('date_column')['value_column']
                          .rolling(window=7).mean()
                          .reset_index()
    }
    
    # Préparer les données pour PostgreSQL
    final_df = aggregations['daily_avg']
    
    # Ajouter des métadonnées
    final_df['processing_date'] = datetime.now()
    final_df['data_version'] = 'v1.0'
    
    context['ti'].xcom_push(key='aggregated_data', value=final_df.to_json())
    
    logging.info(f"Agrégations terminées : {len(final_df)} lignes")
    return len(final_df)

def load_to_postgres(**context):
    """Étape 4: Chargement dans PostgreSQL"""
    aggregated_data = context['ti'].xcom_pull(key='aggregated_data', task_ids='aggregate_task')
    df = pd.read_json(aggregated_data)
    
    # Connexion à PostgreSQL
    engine = create_engine('postgresql://airflow:airflow@postgres/bigdata_db')
    
    # Charger les données
    df.to_sql(
        'cleaned_data',
        engine,
        if_exists='append',
        index=False,
        chunksize=10000,
        method='multi'
    )
    
    logging.info(f"Données chargées dans PostgreSQL : {len(df)} lignes")
    
    # Vérification
    with engine.connect() as conn:
        result = conn.execute("SELECT COUNT(*) FROM cleaned_data")
        count = result.scalar()
        logging.info(f"Total en base : {count} lignes")
    
    return len(df)

# Définition des tâches
extract_task = PythonOperator(
    task_id='extract_from_minio',
    python_callable=extract_from_minio,
    dag=dag,
)

clean_task = PythonOperator(
    task_id='clean_and_transform',
    python_callable=clean_and_transform,
    dag=dag,
)

aggregate_task = PythonOperator(
    task_id='aggregate_data',
    python_callable=aggregate_data,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_to_postgres',
    python_callable=load_to_postgres,
    dag=dag,
)

# Définition des dépendances
extract_task >> clean_task >> aggregate_task >> load_task