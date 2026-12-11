# Azure Cloud & ADLS Gen2 Deployment Guide

This guide walks through deploying the **BTC/USDT 1-Second Analytics Platform** on a Microsoft Azure Linux VM backed by **Azure Data Lake Storage Gen2 (ADLS Gen2)** so the full stack (`Kafka`, `PySpark`, `Airflow`, `Trino`, `dbt`) runs end-to-end with `make build` and `make up-full`.

---

## 1. Architecture & ADLS Gen2 Medallion Layout

When `STORAGE_BACKEND=adls` is set in `.env`, all Bronze, Silver, Gold, Checkpoint, and Trino Metastore data live in a single ADLS Gen2 container using `abfss://` URIs:

```text
abfss://<AZURE_STORAGE_CONTAINER>@<AZURE_STORAGE_ACCOUNT>.dfs.core.windows.net/
├── bronze/historical/                   # Raw Binance Vision & intraday CSVs (uploaded by Airflow)
├── silver/stg_binance_klines_1s/        # Unified Delta Lake table (Spark batch + streaming MERGE)
├── gold/                                # Gold Star Schema Delta tables (written by dbt + Trino)
├── checkpoints/streaming_silver_merge/  # Spark Structured Streaming checkpoints
└── metastore/                           # Trino file-based Hive metastore metadata
```

> **Note:** When `STORAGE_BACKEND=local` (the default in `.env.example`), the stack uses the local `./data` bind mount as before.

---

## 2. Azure VM Sizing Recommendations

Running Kafka (KRaft), Binance WebSocket Producer, Spark Master/Worker, Spark Streaming, Postgres, Airflow (Webserver + Scheduler), Trino, and dbt together requires adequate memory and CPU headroom:

| Tier | Recommended Azure VM SKU | vCPUs | RAM | OS Disk | Best For |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **Minimum (Dev / Daily Incremental)** | `Standard_D4s_v5` | 4 | 16 GB | 128 GB Premium SSD | Running `make up-full` with daily incremental batches and 1s streaming |
| **Recommended (Production / Full Backfill)** | `Standard_D8s_v5` | 8 | 32 GB | 256 GB Premium SSD | Multi-year historical initial loads (315M+ rows), heavy Trino queries, and concurrent Spark jobs |

### Per-Service Memory Budget (16 GB Minimum VM)

| Service | Typical RAM Usage | `.env` Tuning Tip |
| :--- | :--- | :--- |
| Spark Worker + Driver (`spark-batch-job` / `spark-streaming-job`) | 4–6 GB | Set `SPARK_WORKER_MEMORY=4G`, `SPARK_WORKER_CORES=2` (increase to `8G` / `4` on 32 GB VM) |
| Trino Coordinator/Worker (`trinodb/trino:440`) | 2–4 GB | Default JVM settings fit 16 GB; scales automatically on 32 GB |
| Airflow Webserver + Scheduler + Postgres | 2–3 GB | Uses `LocalExecutor` |
| Kafka KRaft + WebSocket Producer | 1–1.5 GB | 24-hour topic retention keeps disk & page cache small |
| Ubuntu OS + Docker overhead | ~1.5 GB | — |

---

## 3. Provision Azure Data Lake Storage Gen2 (ADLS Gen2)

### Option A: Azure Portal
1. Open **Storage accounts** -> **Create**.
2. Choose your **Subscription**, **Resource Group**, and **Region** (pick the same region as your Azure VM to avoid cross-region latency and egress charges).
3. Under **Advanced**, check **Enable hierarchical namespace** (**REQUIRED** for ADLS Gen2 `abfss://` support).
4. Review and **Create** the storage account.
5. In the created Storage Account, go to **Containers** -> **+ Container**, and create a container named `datalake` (or your preferred name).
6. For **Shared Key** auth: go to **Security + networking** -> **Access keys** and copy **Key 1** (`key1`).

### Option B: Azure CLI
```bash
RESOURCE_GROUP="rg-btc-analytics"
LOCATION="westeurope"
STORAGE_ACCOUNT="stbtcanalytics$RANDOM"
CONTAINER_NAME="datalake"

az group create --name "$RESOURCE_GROUP" --location "$LOCATION"

# --enable-hierarchical-namespace true is mandatory for ADLS Gen2
az storage account create \
  --name "$STORAGE_ACCOUNT" \
  --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" \
  --sku Standard_LRS \
  --kind StorageV2 \
  --enable-hierarchical-namespace true

az storage container create \
  --name "$CONTAINER_NAME" \
  --account-name "$STORAGE_ACCOUNT" \
  --auth-mode login

# Retrieve the Storage Account Key (for AZURE_STORAGE_KEY)
az storage account keys list \
  --resource-group "$RESOURCE_GROUP" \
  --account-name "$STORAGE_ACCOUNT" \
  --query "[0].value" -o tsv
```

### Authentication Modes
- **Shared Key (`AZURE_STORAGE_AUTH_TYPE=shared_key`, default):** Requires `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_CONTAINER`, and `AZURE_STORAGE_KEY`.
- **OAuth / Service Principal (`AZURE_STORAGE_AUTH_TYPE=oauth`):** Assign the **Storage Blob Data Contributor** RBAC role on the storage account/container to your Service Principal, then set `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`.

---

## 4. Provision Ubuntu VM & Open Azure Network Security Group (NSG) Ports

1. Create an **Ubuntu 22.04 LTS** or **Ubuntu 24.04 LTS** VM in the same region as your storage account.
2. In the Azure Portal, open your VM -> **Networking** -> **Network settings** -> **Create inbound port rule** for the ports your team needs:

| Service | Host Port (Default) | `.env` Override | Protocol | Recommended Source | Notes |
| :--- | :---: | :---: | :---: | :--- | :--- |
| **SSH** | `22` | — | TCP | Your IP / VPN | VM administration |
| **Airflow UI** | `8085` | `AIRFLOW_PORT` | TCP | Team IP range | Mapped to container `8080`. Set `AIRFLOW_PORT=8080` if you prefer standard port `8080` |
| **Trino UI / JDBC** | `8082` | `TRINO_HOST_PORT` | TCP | Team IP range | Required for browser UI and Power BI / BI clients |
| **Spark Master UI** | `8081` | `SPARK_UI_PORT` | TCP | Team IP range (optional) | Read-only Spark cluster monitoring |
| **Kafka External** | `9092` | `KAFKA_EXTERNAL_HOST` | TCP | Internal / restricted | Only needed if external producers/consumers connect outside Docker; also set `KAFKA_EXTERNAL_HOST=<VM_PUBLIC_IP>` |

> **Security Checklist before opening public ports:**
> - Restrict inbound NSG rules to your team's static IP addresses (avoid `Any` / `0.0.0.0/0` in production).
> - Change `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, and generate a fresh `FERNET_KEY` before starting Airflow on a public VM:
>   ```bash
>   python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
>   ```

---

## 5. Install Docker & Launch the Platform on the Ubuntu VM

SSH into your Azure Ubuntu VM and install Docker Engine, the Compose plugin, `git`, and `make`:

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl git make

sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc

echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

# Allow your user to run docker without sudo (log out and back in afterward)
sudo usermod -aG docker "$USER"
newgrp docker
```

Clone the repository and configure `.env`:

```bash
git clone https://github.com/Gon20000/Bitcoin-Real-Time-Historical-Market-Analytics-Platform.git
cd Bitcoin-Real-Time-Historical-Market-Analytics-Platform

cp .env.example .env
```

Edit `.env` to enable ADLS Gen2 and set your host UID/secrets:

```dotenv
AIRFLOW_UID=1000
DATA_GID=0

# Replace with strong credentials before exposing ports
POSTGRES_PASSWORD=<strong-postgres-password>
AIRFLOW_ADMIN_PASSWORD=<strong-airflow-password>
FERNET_KEY=<generated-fernet-key>

# Optional: expose Airflow on port 8080 instead of 8085
# AIRFLOW_PORT=8080

# Enable Azure ADLS Gen2
STORAGE_BACKEND=adls
AZURE_STORAGE_ACCOUNT=<your-storage-account-name>
AZURE_STORAGE_CONTAINER=datalake
AZURE_STORAGE_AUTH_TYPE=shared_key
AZURE_STORAGE_KEY=<your-storage-account-key>
```

Build the custom images and start the entire stack:

```bash
make build
make up-full
```

Check that all containers are healthy:

```bash
docker compose --profile full-stack ps
```

---

## 6. Verify Spark, Trino, and End-to-End ADLS Gen2 Connectivity

### Step 1: Verify Spark + Delta Lake -> ADLS Gen2
Run the built-in smoke test (writes a 1-row Delta table with `DECIMAL(18, 8)` precision to `abfss://<container>@<account>.dfs.core.windows.net/_healthcheck/...`, reads it back, and cleans up):

```bash
make verify-adls
```

Expected output includes:
```text
[OK] Spark successfully wrote, read, and verified Delta DECIMAL(18, 8) at abfss://...
```

### Step 2: Verify Trino -> ADLS Gen2
Confirm Trino is healthy and its `delta` catalog uses the ADLS Gen2 metastore:

```bash
docker exec btc-trino-engine trino --execute "SHOW SCHEMAS FROM delta"
```

### Step 3: Access the Web UIs
Open in your browser (replace `<VM_PUBLIC_IP>` with your Azure VM's IP):
- **Airflow UI:** `http://<VM_PUBLIC_IP>:8085` (or `:8080` if `AIRFLOW_PORT=8080`)
- **Trino UI:** `http://<VM_PUBLIC_IP>:8082`
- **Spark Master UI:** `http://<VM_PUBLIC_IP>:8081`

### Step 4: Initialize Silver & Run Pipelines
1. In **Airflow UI**, unpause `download_binance_btcusdt_historical`, `daily_btc_batch_and_dbt`, and `streaming_btc_incremental_and_dbt`.
2. For an initial historical backfill or bounded test range, trigger `daily_btc_batch_and_dbt` with custom parameters (e.g., `start_date: 2026-11-01`, `end_date: 2026-11-02`).
3. Confirm data appears in your ADLS Gen2 container under `bronze/historical/`, `silver/stg_binance_klines_1s/`, `gold/`, `checkpoints/`, and `metastore/`.

---

## 7. Troubleshooting

- **`Operation failed: "This endpoint does not support BlobStorageEvents or SoftDelete."` or `HNS not enabled`:**
  ADLS Gen2 `abfss://` requires **Hierarchical Namespace** enabled at storage account creation (`--enable-hierarchical-namespace true`). Standard Blob Storage accounts without HNS cannot serve `abfss://`.
- **Trino fails to start with missing Azure environment variables:**
  Ensure `.env` exists in the repo root and `STORAGE_BACKEND=adls` has `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_CONTAINER`, and either `AZURE_STORAGE_KEY` (`shared_key`) or `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET` (`oauth`). Inspect logs with `docker logs btc-trino-engine`.
- **Spark worker/batch OOM during large backfills:**
  Lower `SPARK_DRIVER_MEMORY` / `SPARK_EXECUTOR_MEMORY` to fit your VM RAM or upgrade the VM to `Standard_D8s_v5` (32 GB).
- **Port conflict on `AIRFLOW_PORT` or `TRINO_HOST_PORT`:**
  Override `AIRFLOW_PORT`, `TRINO_HOST_PORT`, or `SPARK_UI_PORT` in `.env` and run `make up-full`.
