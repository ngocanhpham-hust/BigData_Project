# Data LakeHouse — Phân tích dữ liệu chứng khoán

Hệ thống **Data LakeHouse** phục vụ phân tích dữ liệu chứng khoán, triển khai trên
**Kubernetes**. Hai cách dựng: cụm k3d 3 node trên một máy 16GB RAM (thử nghiệm nhanh, mục 5–6) hoặc K3s với ba VM trên hai Mac (cụm chính để nghiệm thu và benchmark, xem `deploy/k3s`).

## Triển khai và nghiệm thu

1. [Hạ tầng K3s: ba VM trên hai Mac](deploy/k3s/README.md)
2. [Kafka và NiFi](ingestion/README.md)
3. [Spark, Trino, dbt và Airflow](analytics/README.md)
4. [OpenMetadata và lineage](analytics/METADATA.md)

Toàn bộ luồng (NiFi → Kafka → Spark → Iceberg → dbt/Trino, Airflow, OpenMetadata) đã chạy thật
trên cụm K3s ba VM, gồm giá ngày đầy đủ và nến phút thật. Số liệu, đỉnh tài nguyên, sự cố và hạn chế
ghi tại [bảng nghiệm thu](analytics/ACCEPTANCE.md).
Các hướng dẫn k3d bên dưới vẫn phục vụ thử nghiệm một máy.

## 1. Kiến trúc tổng thể

```
Nguồn ngoài (API chứng khoán / DB / file)
        │
        ▼
   [ Apache NiFi ]  ── batch ──▶  [ MinIO raw-zone ]  ─┐
        │                                              │
        └── streaming ──▶ [ Kafka ]                    │
                              │                        │
                              ▼                        ▼
                     [ Spark / Spark Streaming ]  ── Spark-on-K8s
                              │
                              ▼
              [ Apache Iceberg ]  ◀── metadata ── [ PostgreSQL ]
                              │                        (JDBC catalog)
                              ▼
                     [ dbt ]  mô hình hóa dữ liệu
                              │
                              ▼
                     [ Trino ]  truy vấn phân tán
                              │
                              ▼
              [ OpenMetadata ]  catalog & lineage
                              │
                     điều phối: [ Apache Airflow ]
```

**Lớp phục vụ và giám sát:** Spark Structured Streaming ghi cửa sổ 15 phút vào Redis (bộ đệm NoSQL, Iceberg vẫn là nguồn chính); Grafana đọc Redis, Trino và Prometheus; Prometheus cùng node-exporter giám sát CPU, RAM và đĩa của từng node.

**Lưu trữ:** MinIO (S3-compatible) theo mô hình **Medallion 3 vùng**:
`raw-zone` (dữ liệu thô) → `cleansed-zone` (bảng Iceberg ACID) → `curated-zone` (bảng nghiệp vụ).

## 2. Thành phần & phiên bản mục tiêu

| Thành phần | Vai trò | Phiên bản |
|---|---|---|
| k3d / k3s | Cụm Kubernetes 3 node trên Docker | k3s v1.30.14 |
| MinIO | Object storage tương thích S3 | RELEASE.2024-06-13 |
| PostgreSQL | Iceberg JDBC catalog + metadata | 16-alpine |
| Apache Kafka | Message broker (KRaft, không Zookeeper) | 3.7.0 |
| Apache Spark | Xử lý batch + streaming, chạy on-Kubernetes | 3.5.1 |
| Apache Iceberg | Table format (ACID, time travel) | 1.5.2 |
| Apache NiFi | Thu thập & chuẩn hóa dữ liệu | 1.28.1 |
| Trino | SQL query engine phân tán | 483 |
| Apache Airflow | Lập lịch & điều phối | 2.10.5 |
| OpenMetadata | Metadata catalog & lineage | 1.12.15 (Docker) |
| dbt | Mô hình hóa dữ liệu (ELT) | dbt-core 1.9.8, dbt-trino 1.9.3 |
| Redis | Kho NoSQL phục vụ nến mới nhất | 7.2 |
| Grafana | Dashboard đọc Redis, Trino và Prometheus | 11.2.0 |
| Prometheus, node-exporter | Giám sát CPU, RAM, đĩa; cảnh báo | 2.53.2, 1.8.2 |
| GraphFrames | Xử lý đồ thị trên Spark | 0.10.1 |

**Đã cắt để vừa RAM:** Superset, CKAN. OpenMetadata (kèm OpenSearch) chạy bằng Docker trên máy riêng, theo đợt.

## 3. Topology cụm k3d

| Node | Vai trò | Ghi chú |
|---|---|---|
| `k3d-lakehouse-server-0` | control plane + chạy workload | k3s ≤ 0.5 GB |
| `k3d-lakehouse-agent-0` | worker | dữ liệu PVC bind-mount `~/lakehouse-data/k3d-agent0` |
| `k3d-lakehouse-agent-1` | worker | dữ liệu PVC bind-mount `~/lakehouse-data/k3d-agent1` |

Cổng map ra host: MinIO console `30090`, MinIO API `30000`, PostgreSQL `30432`, API server `6445`.

## 4. Cấu trúc thư mục

```
.
├── k8s/                 # manifest Kubernetes, apply theo thứ tự tên file
│   ├── 00-namespace.yaml
│   ├── 02-secrets.yaml
│   ├── 10-minio.yaml
│   ├── 11-minio-buckets-job.yaml
│   └── 20-postgres.yaml
├── scripts/             # create-cluster.sh, k3s-image-sync.sh, open-ui.sh, spark-k8s.sh, backup-lakehouse.sh
├── ingestion/           # Kafka, NiFi (manifest + nifi_flow.py dựng luồng qua REST API)
├── analytics/           # Trino, dbt, chạy toàn bộ dữ liệu, nến phút thật, nghiệm thu, catalog
├── airflow/             # DAG lakehouse_batch_sample
├── deploy/k3s/          # manifest và script dựng cụm K3s ba VM (serving/: Redis, Grafana; monitoring/: Prometheus)
├── spark-jobs/          # job Spark batch & streaming ghi Iceberg
├── dbt/                 # dbt project: staging → marts
├── etl/                 # script lấy dữ liệu API chứng khoán
├── data/                # dữ liệu local — không commit
├── docs/                # planning/, reference/, architecture.md
└── Makefile             # lệnh tiện dụng
```

## 5. Yêu cầu máy

- RAM: **16 GB** (hệ điều hành ~5 GB, còn lại ~11 GB cho Docker)
- Docker Desktop: **Memory 11 GB**, **Disk 100 GB** (Settings → Resources)
- CPU: ≥ 4 vCPU
- Công cụ: `docker`, `kubectl`, `k3d`

```bash
brew install k3d kubectl
```

## 6. Bắt đầu

**Cụm K3s (ba VM trên hai Mac):** dùng [quy trình K3s](deploy/k3s/README.md), rồi chạy
[chạy toàn bộ dữ liệu và kiểm thử](analytics/README.md). Quy trình này có ConfigMap Spark
riêng, phân vai hai worker và lịch bật dịch vụ phù hợp với dung lượng từng máy.

**Thử nghiệm k3d trên một máy** dùng các lệnh dưới đây.

```bash
make cluster-up        # dựng cụm k3d 3 node + MinIO + PostgreSQL
make k8s-status        # xem pod, PVC, service
```

Kiểm tra nhanh:

```bash
kubectl get nodes -o wide
kubectl -n lakehouse get pods,pvc,svc
kubectl -n lakehouse logs job/minio-init-buckets
```

Truy cập MinIO console: <http://localhost:30090> — `admin` / `password123`.

Chi tiết: [`k8s/README.md`](k8s/README.md)

## 7. Ngân sách RAM & chiến lược chạy theo đợt

Trên cụm K3s, các lệnh chạy dữ liệu đầy đủ chạy Spark ở đợt batch/streaming và bật Trino
ở đợt truy vấn. Lịch chạy, bộ nhớ VM và cách bố trí ổ đĩa được ghi trong
[hướng dẫn K3s](deploy/k3s/README.md) và [quy trình chạy dữ liệu đầy đủ](analytics/README.md).

Khi thử bằng k3d một máy, kiểm tra tên tài nguyên qua `make k8s-status` và
chỉ bật các dịch vụ cần cho đợt chạy hiện tại. OpenMetadata có thể chạy
ở đợt riêng theo [hướng dẫn catalog](analytics/METADATA.md).

## 8. Lộ trình thực hiện

- [x] **GĐ 0** — Chốt dữ liệu, kiến trúc, cấu trúc dự án
- [x] **GĐ 1** — Cụm k3d 3 node + namespace + MinIO + PostgreSQL
- [x] **GĐ 2** — Kafka + Spark-on-Kubernetes + NiFi (luồng NiFi 7 processor dựng bằng `ingestion/nifi_flow.py`, chạy mỗi 10 phút; đã nghiệm thu trên cụm K3s)
- [x] **GĐ 3** — Iceberg JDBC catalog + pipeline raw → cleansed (`spark-jobs/batch_ingest.py` MERGE theo khóa; đã chạy giá ngày đầy đủ 4,05 triệu dòng)
- [x] **GĐ 4** — Trino + dbt (9 model, 24 test đạt trên cụm K3s)
- [x] **GĐ 5** — Airflow + OpenMetadata (DAG 4 task chạy đạt; OpenMetadata chạy bằng Docker, nhận 27 bảng và lineage 11 cạnh; chưa có manifest K8s cho OpenMetadata)
- [x] **GĐ 6** — Đo hiệu năng theo pha (đỉnh RAM/CPU trong `analytics/ACCEPTANCE.md`)
- [x] **Mở rộng** — Spark nâng cao (window, join, pivot, UDF, bucketing), MLlib, GraphFrames, chuỗi thời gian, Redis, Grafana, Prometheus, thử chịu lỗi và sao lưu (xem `analytics/ACCEPTANCE.md`)
- [ ] **GĐ 7** — Viết báo cáo + đóng gói (bàn giao đang hoàn thiện)

## 9. Ghi chú

- Mật khẩu trong `k8s/02-secrets.yaml` là **demo**, khớp báo cáo gốc. Không dùng cho môi trường thật.
- Không commit mật khẩu thật, dữ liệu thô, key. Xem `.gitignore`.
- Version ghim cố định để kết quả tái lập được.
- Dữ liệu PVC nằm ở `~/lakehouse-data`, không mất khi xoá cụm.

## 10. Kết quả tóm tắt

Chạy thật trên cụm K3s (ba VM trên hai Mac). Số liệu chi tiết, cách đo và hạn chế ở
[`analytics/ACCEPTANCE.md`](analytics/ACCEPTANCE.md).

- **Kiến trúc:** Lambda-style, đường batch (file giá ngày, Spark, Iceberg) và đường streaming (NiFi, Kafka, Spark Streaming); tầng phục vụ gồm dbt, Trino, Redis và Grafana.
- **Giá ngày:** 4.048.907 dòng vào, 2.649.309 hợp lệ; 99,98% dòng bị loại là ngày không giao dịch (`volume = 0`). dbt: 9 model, 24 test đạt.
- **Nến phút thật:** 3.394 nến, 5 mã, qua NiFi, Kafka, Spark vào Iceberg; chạy lại không tạo trùng.
- **Spark nâng cao:** window, join, pivot và unpivot, UDF, hàm gộp tự viết, bucketing, MLlib, chuỗi thời gian, GraphFrames.
- **Chịu lỗi:** Job tự thử lại, exactly-once vào Iceberg qua lần giết driver, lỗi giữa batch ở job Redis, sao lưu và kiểm tra khôi phục.
- **Giám sát:** Prometheus, node-exporter, cảnh báo đĩa trên 80% và RAM trên 90%.

## 11. Dữ liệu: cách tải và dùng

Dữ liệu chứng khoán **không nằm trong repo** (quá lớn). Bản đầy đủ đính kèm ở GitHub Release
[`data-v1`](https://github.com/ngocanhpham-hust/BigData_Project/releases/tag/data-v1).

| File | Nội dung | Quy mô |
|---|---|---|
| `stock_prices_daily.parquet` | Giá ngày thật của 1.519 mã HOSE/HNX/UPCoM, 2013-01-02 → 2026-10-20 | ~4,05 triệu dòng, 85 MB |
| `dim_symbol.csv` | Danh sách mã: `symbol, company_name, exchange, listed_date, icb_code, sector` | 1.519 mã |
| Nến 1 phút (**thật**) | Lấy qua NiFi từ endpoint công khai không chính thức, 5 mã (xem `ingestion/README.md`) | vài nghìn nến |

### Tải về

```bash
mkdir -p data/raw
gh release download data-v1 --repo ngocanhpham-hust/BigData_Project --dir data/raw
```

Không có `gh` thì tải tay 2 file trên trang release rồi bỏ vào `data/raw/`. Thư mục này nằm trong `.gitignore`, không bị commit.
Muốn test nhanh khi chưa tải: dùng file mẫu ~100 dòng trong `data/sample/`.

### Dùng dữ liệu

```python
import pandas as pd

prices = pd.read_parquet("data/raw/stock_prices_daily.parquet")
symbols = pd.read_csv("data/raw/dim_symbol.csv", dtype={"icb_code": str})

df = prices.merge(symbols[["symbol", "sector"]], on="symbol")
print(df[df.symbol == "VNM"].tail())
```

- Giá tính bằng **nghìn đồng**. `adj_*` là giá đã điều chỉnh cổ tức/chia tách, tính MA hay lợi suất nên dùng `adj_close`.
- Dòng có `volume = 0` là ngày mã không giao dịch (nhiều ở UPCoM), nên lọc `volume > 0` khi phân tích.
- `sector` là ngành ICB cấp supersector (19 nhóm, ví dụ `Banks`, `Technology`).

### Chạy pipeline Spark → Iceberg (thử nhanh trên máy, không cần K8s)

```bash
make ingest-local      # cần Java 8/11/17 và pyspark 3.5.1; ghi bảng iceberg.stock.stock_prices_daily
```

Trên K8s: đưa `stock_prices_daily.parquet` vào bucket `raw-zone`, rồi `spark-submit` job
với `--packages` Iceberg/hadoop-aws/postgresql (xem `Makefile`). Kết quả bản thử: 4.048.907 dòng thô → 2.649.309 dòng hợp lệ trên cụm K3s (số đo ở `analytics/ACCEPTANCE.md`).

Chi tiết schema, nguồn dữ liệu và cách cào lại: [`etl/README.md`](etl/README.md).
