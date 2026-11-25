# syntax=docker/dockerfile:1
# The RFed node in Python (`python -m rfed`), on RNS and LXMF installed from PyPI unmodified.
# Built and pushed by .github/workflows/build-rfed-python.yml; deploy/NAS.md says how it is run.
FROM python:3.13-slim

# The commit the image is built from, which the node names in its status.json ("build").
ARG RFED_PYTHON_COMMIT=local
ENV RFED_PYTHON_COMMIT=${RFED_PYTHON_COMMIT} \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY requirements.txt /app/requirements.txt
# RNS and LXMF as published on PyPI, unmodified. RNS, LXMF and pyserial carry no licence file in their
# packages, so their texts are in licenses/, which goes to /licenses with ours (licenses/README.md).
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY rfed/ /app/rfed/
COPY LICENSE README.md /app/
COPY LICENSE /licenses/LICENSE
COPY licenses/ /licenses/

# The node's folder: its settings, identity and store, LXMF's folder, Reticulum's folder
# `reticulum` with its config, the log, and status.json. It runs as root, as rfed's image does.
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "rfed", "--config", "/data", "--rnsconfig", "/data/reticulum", "--logfile", "/data/rfed.log"]
