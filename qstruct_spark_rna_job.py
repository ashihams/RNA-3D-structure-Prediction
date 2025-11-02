import sys, json
from pyspark.sql import SparkSession

def main(inp, outp, kafka_bootstrap):
    spark = SparkSession.builder.appName("QStructRNA_Demo").getOrCreate()
    sc = spark.sparkContext
    seq = "".join(sc.textFile(inp).filter(lambda l: not l.startswith(">")).map(lambda l: l.strip()).collect()).upper()
    metrics = {"length": len(seq), "counts": {b: seq.count(b) for b in "ACGU"}}
    sc.parallelize([json.dumps(metrics)],1).saveAsTextFile(outp.rstrip('/') + '/metrics_demo')
    try:
        from kafka import KafkaProducer
        p = KafkaProducer(bootstrap_servers=[kafka_bootstrap], value_serializer=lambda v: json.dumps(v).encode())
        p.send("rna_processing_topic", {"stage":"demo_processing_started","metrics":metrics})
        p.send("rna_output_topic", {"stage":"demo_done","metrics":metrics})
        p.flush(); p.close()
    except Exception as e:
        print("Kafka publish failed:", e)
    print("✅ Demo metrics:", metrics)
    spark.stop()

if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
