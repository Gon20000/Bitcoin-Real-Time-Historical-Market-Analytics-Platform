FROM apache/spark:3.5.0

USER root

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV UV_PYTHON_INSTALL_DIR=/opt/python

# Match Airflow's Python 3.11 runtime across Spark driver and workers
RUN uv python install 3.11 \
    && PYTHON_BIN="$(uv python find --managed-python 3.11)" \
    && chmod -R a+rX /opt/python \
    && ln -sf "${PYTHON_BIN}" /usr/local/bin/python3.11 \
    && ln -sf /usr/local/bin/python3.11 /usr/local/bin/python3 \
    && rm -rf /root/.cache/uv

ENV PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11

USER 185
