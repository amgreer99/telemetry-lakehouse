FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_ROOT_USER_ACTION=ignore
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && python - <<'PY'
import duckdb, glob, os
c = duckdb.connect()
here = os.path.dirname(duckdb.__file__)
for f in glob.glob(os.path.join(here, "..", "duckdb_extension_*", "extensions", "*", "*.duckdb_extension")):
    c.execute(f"INSTALL '{f}'")
for e in ("httpfs", "ducklake", "postgres_scanner"):
    c.execute(f"LOAD {e}")
print(c.execute("SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded").fetchall())
PY
ENV PYTHONPATH=/opt/lake/lake:/opt/lake
WORKDIR /opt/lake/lake
