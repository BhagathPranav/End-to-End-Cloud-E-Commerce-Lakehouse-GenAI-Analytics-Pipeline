FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64 \
    SPARK_JARS_DIR=/opt/spark-jars

# Install OpenJDK 17 (arch-agnostic symlink fallback for amd64/arm64) and curl
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sfn /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/default-java

ENV JAVA_HOME=/usr/lib/jvm/default-java

# Pre-download Hadoop-AWS & AWS SDK Bundle JARs compatible with PySpark 3.5.3
RUN mkdir -p ${SPARK_JARS_DIR} && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o ${SPARK_JARS_DIR}/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o ${SPARK_JARS_DIR}/aws-java-sdk-bundle-1.12.262.jar

WORKDIR /app

# Install Python dependencies
COPY pyproject.toml ./
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
      "pyspark==3.5.3" \
      "boto3>=1.34.0" \
      "duckdb>=1.1.0" \
      "google-genai>=0.8.0" \
      "openai>=1.50.0" \
      "pandas>=2.2.0" \
      "psycopg2-binary>=2.9.9" \
      "pyarrow>=15.0.0" \
      "pydantic>=2.7.0" \
      "pydantic-settings>=2.4.0" \
      "requests>=2.31.0" \
      "sqlglot>=25.0.0" \
      "streamlit>=1.38.0" \
      "pytest>=8.0.0" && \
    python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL httpfs;')"

COPY . .

EXPOSE 8501

CMD ["streamlit", "run", "src/ui/app.py", "--server.port=8501", "--server.address=0.0.0.0"]
