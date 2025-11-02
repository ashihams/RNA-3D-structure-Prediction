#!/usr/bin/env python3
"""
nufold_worker.py

Kafka consumer worker for "RNA jobs" that:
 - reads job messages from Kafka topic (JSON: { "job_id": "...", "hdfs_path": "..." })
 - downloads FASTA from HDFS to a local temp dir
 - runs a local RNA modeling script to produce a PDB (invokes an external Python script or binary)
 - uploads the resulting PDB (and a small JSON result) back to HDFS output directory
 - publishes a completion message to a results Kafka topic

Edit the CONFIG section below before running.

Dependencies:
  - kafka-python (install with: python3 -m pip install --user kafka-python)
  - a working `hdfs` CLI in PATH (from Hadoop installation) or compatible hdfs client
  - the RNA_SCRIPT must be a path accessible from this environment (WSL path, not Windows C:\ path)
"""

from kafka import KafkaConsumer, KafkaProducer
import subprocess
import tempfile
import uuid
import json
import os
import shutil
import logging
import time
import sys
import traceback

# ---------------- CONFIG - edit these ----------------
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_JOBS = "rna_jobs"
TOPIC_RESULTS = "rna_results"

# HDFS output directory where worker will write results (must exist or be creatable)
HDFS_OUTPUT_DIR = f"/user/{os.getenv('USER','vaishnavi')}/rna/output"

# Path to your RNA modeling script executable (must run from WSL if using WSL).
# Example: "/home/vaishnavi/qstruct-project/colabnufold.py"
RNA_SCRIPT = "/home/vaishnavi/qstruct-project/colabnufold.py"

# Command template used to run the RNA script. It will be formatted with:
#   {input_fasta} and {output_pdb}
# Example expects script usage: python3 script --input <fasta> --output <pdb>
RNA_CMD_TEMPLATE = ["python3", RNA_SCRIPT, "--input", "{input_fasta}", "--output", "{output_pdb}"]

# Kafka consumer group id
CONSUMER_GROUP = "nufold_workers_group"
# -----------------------------------------------------

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("nufold_worker")


def run_cmd(cmd, check=True, capture_output=False, env=None):
    """Run a subprocess command list, returns CompletedProcess or raises CalledProcessError."""
    LOG.debug("CMD: %s", " ".join(cmd))
    return subprocess.run(cmd, check=check, text=True,
                          capture_output=capture_output, env=env)


def hdfs_get(hdfs_path, local_dir):
    """Download a file from HDFS to local_dir using hdfs dfs -get -f <hdfs_path> <local_dir>."""
    LOG.info("Downloading %s to %s", hdfs_path, local_dir)
    run_cmd(["hdfs", "dfs", "-get", "-f", hdfs_path, local_dir])


def hdfs_put(local_file, hdfs_dest_dir):
    """Upload local_file to hdfs_dest_dir (creates dir if needed). Returns HDFS path."""
    # ensure dest dir exists
    run_cmd(["hdfs", "dfs", "-mkdir", "-p", hdfs_dest_dir])
    # put the file
    run_cmd(["hdfs", "dfs", "-put", "-f", local_file, hdfs_dest_dir])
    # build returned path
    basename = os.path.basename(local_file)
    dest_path = hdfs_dest_dir.rstrip("/") + "/" + basename
    LOG.info("Uploaded %s -> %s", local_file, dest_path)
    return dest_path


def run_rna_model(local_fasta, local_pdb, timeout_sec=1800):
    """
    Run the RNA modeling script.
    The RNA_CMD_TEMPLATE should be adapted to how your script is invoked.
    Raises RuntimeError on failure.
    """
    cmd = [p.format(input_fasta=local_fasta, output_pdb=local_pdb) for p in RNA_CMD_TEMPLATE]
    LOG.info("Running RNA model: %s", " ".join(cmd))
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout_sec)
    LOG.info("Model stdout:\n%s", proc.stdout.strip())
    if proc.returncode != 0:
        LOG.error("Model stderr:\n%s", proc.stderr.strip())
        raise RuntimeError("RNA model failed: " + proc.stderr.strip())
    if not os.path.exists(local_pdb):
        raise RuntimeError("RNA model completed but output PDB not found: " + local_pdb)
    LOG.info("Model finished, output: %s", local_pdb)


def process_job(job):
    """
    job is expected to be a dict with at least:
      { "job_id": "<id>", "hdfs_path": "/user/..../file.fasta" }
    Returns a result dict to publish to results topic.
    """
    job_id = job.get("job_id") or str(uuid.uuid4())
    hdfs_path = job.get("hdfs_path")
    if not hdfs_path:
        raise ValueError("job.hdfs_path is required")

    LOG.info("Processing job %s -> %s", job_id, hdfs_path)
    td = tempfile.mkdtemp(prefix="nufold_")
    try:
        # 1) fetch fasta
        try:
            hdfs_get(hdfs_path, td)
        except subprocess.CalledProcessError as e:
            raise RuntimeError(f"HDFS get failed: {e}")

        # find the file we just downloaded
        local_fasta = None
        for name in os.listdir(td):
            if name.lower().endswith((".fasta", ".fa", ".ffn", ".fna")) or name:
                # choose first file (the HDFS -get will place the file into td)
                local_fasta = os.path.join(td, name)
                break
        if not local_fasta or not os.path.exists(local_fasta):
            raise RuntimeError("Local FASTA not found after hdfs get")

        # 2) run model, writing to a numbered pdb file inside tmp dir
        local_pdb = os.path.join(td, f"{job_id}.pdb")
        run_rna_model(local_fasta, local_pdb)

        # 3) upload PDB and a small JSON summary to HDFS output dir
        # create a job-specific subdir
        hdfs_job_dir = HDFS_OUTPUT_DIR.rstrip("/") + "/" + job_id
        pdb_hdfs_path = hdfs_put(local_pdb, hdfs_job_dir)

        summary = {
            "job_id": job_id,
            "hdfs_input": hdfs_path,
            "hdfs_output_pdb": pdb_hdfs_path,
            "worker": os.uname().nodename,
            "status": "success",
            "timestamp": int(time.time())
        }
        # write JSON locally and upload
        summary_local = os.path.join(td, f"{job_id}.json")
        with open(summary_local, "w") as fh:
            json.dump(summary, fh, indent=2)
        summary_hdfs_path = hdfs_put(summary_local, hdfs_job_dir)

        return summary

    finally:
        # cleanup local temp dir
        try:
            shutil.rmtree(td)
        except Exception:
            LOG.warning("Failed to remove temp dir %s", td)


def main():
    # sanity checks
    if not os.path.exists(RNA_SCRIPT):
        LOG.warning("RNA_SCRIPT does not exist: %s", RNA_SCRIPT)
        LOG.warning("Make sure RNA_SCRIPT is accessible from this environment (WSL path if using WSL).")

    # set up Kafka consumer and producer
    LOG.info("Connecting to Kafka at %s", KAFKA_BOOTSTRAP)
    consumer = KafkaConsumer(
        TOPIC_JOBS,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        group_id=CONSUMER_GROUP,
        enable_auto_commit=True,
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    LOG.info("Worker started, listening on topic %s", TOPIC_JOBS)
    try:
        for msg in consumer:
            try:
                job = msg.value
                LOG.info("Received message: %s", job)
                result = process_job(job)
                # publish completion/result
                LOG.info("Publishing result for job %s", result.get("job_id"))
                producer.send(TOPIC_RESULTS, value=result)
                producer.flush()  # ensure it's sent
            except Exception as e:
                # publish a failed result too (optional)
                err_info = {
                    "job_id": job.get("job_id") if isinstance(job, dict) else None,
                    "status": "error",
                    "error": str(e),
                    "trace": traceback.format_exc(),
                    "timestamp": int(time.time())
                }
                LOG.exception("Failed to process job: %s", e)
                try:
                    producer.send(TOPIC_RESULTS, value=err_info)
                    producer.flush()
                except Exception:
                    LOG.exception("Failed to publish error message to Kafka")
    except KeyboardInterrupt:
        LOG.info("Interrupted, shutting down.")
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        try:
            producer.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
