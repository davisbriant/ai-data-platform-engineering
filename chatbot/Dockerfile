# Use a slim, stable Python base image to keep the container lightweight
FROM python:3.11-slim

# Set system-level environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    STREAMLIT_SERVER_PORT=8501 \
    STREAMLIT_SERVER_HEADLESS=true \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false \
    DUCKDB_EXTENSIONS_DIR=/opt/duckdb/extensions

# Create and set working directories inside the container
WORKDIR /app

# Install system utilities needed for downloading and extraction tasks
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Create the specific directory matching DuckDB's expected compiler structure
RUN mkdir -p /opt/duckdb/extensions/v1.1.2/linux_amd64_gcc4/

# Download and extract the explicit binary .gz components
RUN curl -SL http://extensions.duckdb.org/v1.1.2/linux_amd64_gcc4/aws.duckdb_extension.gz | gunzip > /opt/duckdb/extensions/v1.1.2/linux_amd64_gcc4/aws.duckdb_extension && \
    curl -SL http://extensions.duckdb.org/v1.1.2/linux_amd64_gcc4/httpfs.duckdb_extension.gz | gunzip > /opt/duckdb/extensions/v1.1.2/linux_amd64_gcc4/httpfs.duckdb_extension && \
    curl -SL http://extensions.duckdb.org/v1.1.2/linux_amd64_gcc4/iceberg.duckdb_extension.gz | gunzip > /opt/duckdb/extensions/v1.1.2/linux_amd64_gcc4/iceberg.duckdb_extension

# Ensure universal read permissions across the downloaded extensions
RUN chmod -R 755 /opt/duckdb

# Copy only the dependency file first to leverage Docker's caching layers
COPY requirements.txt .

# Install Python packages
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of your application source code into the container
COPY . .

# Inform Docker that the container listens on network port 8501 at runtime
EXPOSE 8501

# Run the Streamlit application automatically when the container starts
CMD ["streamlit", "run", "app.py"]
