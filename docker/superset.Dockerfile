FROM apache/superset:6.1.0
USER root
# mysqlclient is required by Superset's MySQL engine spec (imports MySQLdb)
RUN apt-get update && apt-get install -y --no-install-recommends gcc pkg-config default-libmysqlclient-dev \
 && rm -rf /var/lib/apt/lists/*
RUN . /app/.venv/bin/activate && uv pip install pymysql cryptography mysqlclient
USER superset
