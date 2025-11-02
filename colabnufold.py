#!/usr/bin/env python3
# Cleaned-from-Colab version of ColabNuFold.ipynb
# Removes Colab magics and UI; runnable as a normal Python script.
# NOTE: still expects required binaries (nhmmer, hmmbuild, run_nufold.py) and data/checkpoints present.

import os
import sys
import time
import gzip
import shutil
import random
import string
import logging
import tempfile
import subprocess
from tqdm import tqdm  # pip install tqdm if not present

logging.basicConfig(level=logging.INFO)
LOGS_FILE = "logs.txt"

def run_shell(cmd, check=True, capture_output=False, shell=False):
    """Run a shell command (list or string). Returns CompletedProcess or raises."""
    logging.info("RUN: %s", cmd)
    return subprocess.run(cmd, check=check, shell=shell, stdout=(subprocess.PIPE if capture_output else None), stderr=(subprocess.PIPE if capture_output else None), text=True)

def safe_rmtree(path):
    try:
        shutil.rmtree(path)
    except FileNotFoundError:
        pass
    except Exception as e:
        logging.warning("Failed to rmtree %s: %s", path, e)

def ensure_dir(path):
    os.makedirs(path, exist_ok=True)

def download_with_wget(url, dest):
    ensure_dir(os.path.dirname(dest) or ".")
    return run_shell(["wget", "-O", dest, url])

def download_with_urllib(url, dest):
    import urllib.request
    ensure_dir(os.path.dirname(dest) or ".")
    urllib.request.urlretrieve(url, dest)

# ----------------- Config / CLI -----------------
import argparse
parser = argparse.ArgumentParser(description="Run NuFold (cleaned Colab script)")
parser.add_argument("--input", "-i", required=False, help="input FASTA file")
parser.add_argument("--output", "-o", required=False, help="output PDB path")
parser.add_argument("--job-name", default=None, help="job name (optional)")
parser.add_argument("--num-recycles", type=int, default=3, help="num recycles for NuFold")
parser.add_argument("--msa-pipeline", choices=["rMSA","AlphaFold3"], default="AlphaFold3", help="Which MSA pipeline to use")
parser.add_argument("--db-dir", default="/tmp/rna_databases", help="database dir for AF3 MSA")
parser.add_argument("--n_cpu", type=int, default=2, help="cpus for some tools")
args = parser.parse_args()

# If input provided via CLI, use it; otherwise script can still create a sample sequence/job
if args.input:
    input_fasta = args.input
else:
    # build a simple test fasta if no input
    job_default = args.job_name or "testjob"
    seq = "GGAGAGUAGAUGAUUCGCGUUAAGUGUGUGUGAAUGGGAUGUCGUCACACAACGAAGCGAGAGCGCGGUGAAUCAUUGCAUCCGCUCCA"
    input_fasta = os.path.abspath(f"/tmp/{job_default}.fasta")
    with open(input_fasta, "w") as f:
        f.write(f">{job_default}\n{seq}\n")
    logging.info("Wrote test FASTA to %s", input_fasta)

output_pdb = args.output or os.path.abspath(f"/tmp/{os.path.basename(input_fasta).replace('.fasta','')}.pdb")

# directories used by original notebook
DB_DIR = args.db_dir
ensure_dir(DB_DIR)
ensure_dir("nufold_output")
ensure_dir("jobs")

# Some notebook variables (kept for compatibility)
msa_pipeline = args.msa_pipeline
num_recycles = args.num_recycles
n_cpu = args.n_cpu
use_rfam_db = True
use_rnacentral_db = True
use_ntrna_db = False
time_limit_minutes = 120
max_sequences_per_db = 10000
e_value = 0.001

# ---------- Helper utilities (from original) ----------
def random_string(length=10):
    letters = string.ascii_lowercase
    return "".join(random.choice(letters) for _ in range(length))

def parse_fasta(fasta_string):
    sequences = []
    descriptions = []
    lines = fasta_string.strip().split("\n")
    current_seq = ""
    current_desc = ""
    for line in lines:
        if line.startswith(">"):
            if current_seq:
                sequences.append(current_seq)
                descriptions.append(current_desc)
            current_desc = line[1:].strip()
            current_seq = ""
        else:
            current_seq += line.strip()
    if current_seq:
        sequences.append(current_seq)
        descriptions.append(current_desc)
    return sequences, descriptions

# Minimal run_command wrapper used by some parts
def run_command_capture(cmd_list, name="cmd"):
    try:
        cp = subprocess.run(cmd_list, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        return cp.stdout, cp.stderr
    except subprocess.CalledProcessError as e:
        logging.error("%s failed: stdout=%s stderr=%s", name, e.stdout, e.stderr)
        raise

# ---------- Replace notebook magics that were failing ----------
# Remove any leftover notebook magic temporary dirs
safe_rmtree("sample_data")

# Example: make a small helper to run ipknot if present
def run_ipknot(fasta_path, output_path):
    # original: !../../../ipknot {fasta_filename} > {fasta_filename.replace('.fasta', '')}.ipknot.ss
    ipknot_bin = os.path.abspath("./ipknot")
    if os.path.exists(ipknot_bin):
        try:
            run_shell([ipknot_bin, fasta_path], check=True)
            logging.info("Ran ipknot for %s", fasta_path)
        except Exception as e:
            logging.warning("ipknot run failed: %s", e)
    else:
        logging.info("ipknot binary not found at %s, skipping", ipknot_bin)

# ---------- MSA / Nhmmer helpers (kept minimal) ----------
class Nhmmer:
    def __init__(self, binary_path="nhmmer", hmmalign_binary_path="hmmalign", hmmbuild_binary_path="hmmbuild", database_path=None, n_cpu=2, e_value=1e-3, max_sequences=10000, alphabet="rna", time_limit_minutes=None):
        self.binary_path = binary_path
        self.hmmalign_binary_path = hmmalign_binary_path
        self.hmmbuild_binary_path = hmmbuild_binary_path
        self.db_path = database_path
        self.e_value = e_value
        self.n_cpu = n_cpu
        self.max_sequences = max_sequences
        self.alphabet = alphabet
        self.time_limit_seconds = (time_limit_minutes * 60 if time_limit_minutes else None)

    def query(self, target_sequence):
        # Create tmp fasta, run nhmmer -A output.sto etc.
        with tempfile.TemporaryDirectory() as tmpd:
            input_fasta = os.path.join(tmpd, "q.fasta")
            output_sto = os.path.join(tmpd, "out.sto")
            with open(input_fasta, "w") as f:
                f.write(">query\n" + target_sequence + "\n")
            cmd = [self.binary_path, "-o", "/dev/null", "--noali", "--cpu", str(self.n_cpu), "-E", str(self.e_value), "-A", output_sto, input_fasta, self.db_path]
            logging.info("Running nhmmer: %s", " ".join(cmd))
            try:
                run_shell(cmd)
            except Exception as e:
                logging.warning("nhmmer failed: %s", e)
                return f">query\n{target_sequence}\n"
            # very minimal conversion: just return query as an A3M if nhmmer produced nothing
            if os.path.exists(output_sto) and os.path.getsize(output_sto) > 0:
                # conversion to a3m would be implemented here; fallback to query only for safety
                return f">query\n{target_sequence}\n"
            else:
                return f">query\n{target_sequence}\n"

# Example wrapper for running NuFold (calls the existing run_nufold.py script)
def run_nufold_script(input_fasta, output_pdb, num_recycles=3, checkpoints_path=None):
    # locate run_nufold.py (assume in same directory as this script or specified)
    candidates = [
        os.path.join(os.getcwd(), "run_nufold.py"),
        os.path.join(os.path.dirname(__file__), "run_nufold.py"),
        "/content/run_nufold.py",
        "/home/vaishnavi/run_nufold.py",
    ]
    run_script = None
    for c in candidates:
        if os.path.exists(c):
            run_script = c
            break
    if not run_script:
        raise FileNotFoundError("run_nufold.py not found in candidates: " + ", ".join(candidates))

    ckpt_arg = []
    if checkpoints_path:
        ckpt_arg = ["--ckpt_path", checkpoints_path]

    cmd = ["python3", run_script] + ckpt_arg + ["--input_fasta", input_fasta, "--output_dir", os.path.dirname(output_pdb), "--config_preset", "initial_training", "--recycle", str(num_recycles)]
    logging.info("Running NuFold command: %s", " ".join(cmd))
    # run and capture output; may be long-running
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    logging.info("NuFold stdout: %s", proc.stdout[:1000])
    logging.info("NuFold stderr: %s", proc.stderr[:1000])
    if proc.returncode != 0:
        raise RuntimeError("NuFold command failed: " + proc.stderr)
    # After running, the run_nufold.py script should have written PDBs; pick one matching prefix
    outdir = os.path.dirname(output_pdb)
    # Find any .pdb in outdir (fallback)
    for fname in os.listdir(outdir):
        if fname.endswith(".pdb"):
            candidate = os.path.join(outdir, fname)
            # move/rename the first found to desired output name (if different)
            if candidate != output_pdb:
                shutil.copy(candidate, output_pdb)
            return output_pdb
    raise RuntimeError("No PDBs found after NuFold run in " + outdir)

# ---------- Main quick-run flow ----------
def main():
    logging.info("Starting cleaned NuFold runner")
    # Run a minimal MSA or skip (we use the query-only fallback)
    with open(LOGS_FILE, "w") as lof:
        lof.write("Started\n")

    # try ipknot for secondary structure if present
    run_ipknot(input_fasta, None)

    # Prepare output directory for this job
    job_name = args.job_name or os.path.basename(input_fasta).replace(".fasta", "")
    job_output_dir = os.path.join("nufold_output", job_name)
    ensure_dir(job_output_dir)
    # copy input into job dir
    shutil.copy(input_fasta, os.path.join(job_output_dir, os.path.basename(input_fasta)))

    # run NuFold (this is the heavy/ML step)
    try:
        run_nufold_script(os.path.join(job_output_dir, os.path.basename(input_fasta)),
                          os.path.join(job_output_dir, f"{job_name}.pdb"),
                          num_recycles=num_recycles)
    except Exception as e:
        logging.error("NuFold run failed: %s", e)
        raise

    # Optionally create pLDDT plot or do lightweight postprocessing - here we just log success
    logging.info("NuFold finished. Output expected in %s", job_output_dir)
    print("Output PDB(s) should be in:", job_output_dir)

if __name__ == "__main__":
    main()
