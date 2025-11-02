# spark_produce_jobs.py (run from spark driver)
from pyspark.sql import SparkSession
from kafka import KafkaProducer
import json, os

HDFS_INPUT = "hdfs://namenode:9000/user/rna/input"
KAFKA = "kafka:9092"

spark = SparkSession.builder.appName("RNAJobProducer").getOrCreate()
rdd = spark.sparkContext.wholeTextFiles(HDFS_INPUT)  # (path, content)

producer = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode('utf-8'))

for path, content in rdd.collect():
    job_id = os.path.basename(path).split('.')[0]
    payload = {"job_id": job_id, "fasta_hdfs_path": path}
    producer.send("rna_jobs", payload)
    print("Published job", job_id)

producer.flush()
producer.close()
spark.stop()
