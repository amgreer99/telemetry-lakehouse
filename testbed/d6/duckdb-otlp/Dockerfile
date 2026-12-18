# duckdb-otlp v0.10.0 release binary (SHA256 checked against the release's SHA256SUMS) with DuckDB 2.0.0 extensions
# from the PyPI extension wheels, because extensions.duckdb.org and ghcr.io blobs are not reachable here.
FROM debian:bookworm-slim
COPY duckdb-otlp /usr/local/bin/duckdb-otlp
COPY ext/ /duckdb-home/.duckdb/extensions/v2.0.0/linux_amd64/
ENV HOME=/duckdb-home DUCKDB_OTLP_DATA_DIR=/data DUCKDB_OTLP_HOST=0.0.0.0 DUCKDB_OTLP_HTTP_PORT=4318
RUN mkdir -p /data
EXPOSE 4317 4318 9494
ENTRYPOINT ["/usr/local/bin/duckdb-otlp"]
