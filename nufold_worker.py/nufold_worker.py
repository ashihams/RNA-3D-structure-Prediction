# nufold_worker.py
import os, subprocess, json, time
from kafka import KafkaConsumer, KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
HDFS = os.getenv("HDFS_NAMENODE_URI", "hdfs://namenode:9000")

consumer = KafkaConsumer('rna_jobs',
                         bootstrap_servers=KAFKA,
                         value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                         auto_offset_reset='earliest',
                         enable_auto_commit=True)
producer = KafkaProducer(bootstrap_servers=KAFKA,
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

for msg in consumer:
    job = msg.value
    job_id = job.get("job_id", f"job_{int(time.time())}")
    fasta_hdfs = job["fasta_hdfs_path"]
    workdir = f"/tmp/{job_id}"
    os.makedirs(workdir, exist_ok=True)
    local_fasta = os.path.join(workdir, os.path.basename(fasta_hdfs))

    try:
        print("Getting FASTA from HDFS:", fasta_hdfs)
        subprocess.check_call(f"hdfs dfs -get -f {fasta_hdfs} {local_fasta}", shell=True)

        # Run your Colab pipeline (wrapped into run_nufold.py)
        cmd = f"python3 /opt/nufold/run_nufold.py --input {local_fasta} --output {workdir}"
        print("Running NuFold:", cmd)
        subprocess.check_call(cmd, shell=True)

        # Push outputs to HDFS
        hdfs_out = f"/user/rna/output/{job_id}"
        subprocess.check_call(f"hdfs dfs -mkdir -p {hdfs_out}", shell=True)
        subprocess.check_call(f"hdfs dfs -put -f {workdir}/* {hdfs_out}/", shell=True)

        # Publish completion
        producer.send("rna_results", {"job_id":job_id, "status":"COMPLETED", "hdfs_output":hdfs_out})
        producer.flush()
        print("Job completed:", job_id)
    except Exception as e:
        print("Job failed:", e)
        producer.send("rna_results", {"job_id":job_id, "status":"FAILED", "error": str(e)})
        producer.flush()
