FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    python3 python3-pip python3-dev git wget unzip zstd hmmer build-essential procps \
    && apt-get clean

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/nufold
# copy worker code & run script into container
COPY nufold_worker.py run_nufold.py /opt/nufold/
# (optional) copy checkpoints if available
COPY checkpoints/ /opt/nufold/checkpoints/

ENTRYPOINT ["python3", "/opt/nufold/nufold_worker.py"]
