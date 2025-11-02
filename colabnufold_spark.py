import os,sys,subprocess,json
from kafka import KafkaProducer

def send_event(topic, data, bootstrap="localhost:9092"):
    try:
        p = KafkaProducer(bootstrap_servers=[bootstrap], value_serializer=lambda v: json.dumps(v).encode('utf-8'))
        p.send(topic, data); p.flush(); p.close()
    except Exception as e:
        print("Kafka send failed:", e)

if __name__ == "__main__":
    # usage: colabnufold_spark.py <input_fasta_local_path> <output_dir_local_path>
    input_fasta = sys.argv[1]
    output_dir = sys.argv[2]
    send_event("rna_processing_topic", {"stage":"start_nufold","file":os.path.basename(input_fasta)})
    # run the original script run_nufold.py (ensure path to it and checkpoints are set)
    cmd = ["python3", "/mnt/c/qstruct-project/NuFold-master/run_nufold.py", "--input_fasta", input_fasta, "--output_dir", output_dir]
    ret = subprocess.call(cmd)
    if ret == 0:
        send_event("rna_output_topic", {"stage":"nufold_done","output_dir":output_dir})
    else:
        send_event("rna_processing_topic", {"stage":"nufold_failed","rc":ret})
