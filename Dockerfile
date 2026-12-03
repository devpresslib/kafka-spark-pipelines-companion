FROM spark:4.0.1-java21-python3
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/book-venv \
    && /opt/book-venv/bin/python -m pip install --no-cache-dir 'psycopg[binary]==3.2.10' \
    && mkdir -p /work/checkpoint /work/ivy \
    && chown -R 185:0 /work
COPY --chown=185:0 stream.py /work/stream.py
USER 185
