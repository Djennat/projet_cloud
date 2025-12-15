import boto3
from minio import Minio

# Configuration MiniO
minio_client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

# Créer un bucket
bucket_name = "bigdata-bucket"
if not minio_client.bucket_exists(bucket_name):
    minio_client.make_bucket(bucket_name)
    print(f"Bucket {bucket_name} créé avec succès")

# Upload d'un fichier exemple
minio_client.fput_object(
    bucket_name,
    "raw_data/large_dataset.csv",
    "./data/large_dataset.csv"
)
print("Fichier uploadé dans MiniO")