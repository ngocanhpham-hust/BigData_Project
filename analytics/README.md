# Nghiệm thu và phân tích Lakehouse

Dùng đúng context của cụm đã dựng từ `deploy/k3s`. Cài Python 3.11 và tạo môi
trường riêng cho dbt. Ví dụ:

```bash
python3.11 -m venv ~/.venv-lakehouse-dbt
~/.venv-lakehouse-dbt/bin/pip install -r analytics/requirements.txt
export DBT_BIN="$HOME/.venv-lakehouse-dbt/bin/dbt"
export DBT_PYTHON="$HOME/.venv-lakehouse-dbt/bin/python"
```

## 1. Batch → Trino → dbt

```bash
bash analytics/trino.sh start
SPARK_DRIVER_NODE_ROLE=storage bash analytics/pipeline.sh smoke
```

Smoke đưa dữ liệu mẫu vào MinIO và ghi bảng daily dùng chung. Dùng trên
cụm thử. dbt cũng ghi vào schema `iceberg.analytics` dùng chung. Lệnh chạy
kiểm tra Trino đọc daily table, nạp dimension CSV vào seed, chạy model và test.
Catalog JDBC V0 dùng bảng vật lý cho staging/intermediate/marts.
Các lần chạy lại cần dùng seed tương ứng với toàn bộ mã đã có trong daily table.
Dữ liệu mẫu ngắn có thể chưa đủ phiên cho MA50, MA200 và bảng biến động 252 phiên.

## 2. Kafka → Spark → Iceberg

```bash
bash ingestion/kafka.sh apply
bash ingestion/kafka.sh publish
SPARK_DRIVER_NODE_ROLE=storage bash analytics/pipeline.sh stream
SPARK_DRIVER_NODE_ROLE=storage bash analytics/pipeline.sh stream
```

Hai lệnh stream dùng cùng checkpoint và không phát thêm message giữa hai lần.
Đối chiếu log `[verify]` của hai lần để kiểm tra số dòng raw/minute giữ nguyên.
Chạy SQL trong `analytics/demo.sql` qua Trino sau khi có cả batch lẫn stream.

## 3. Điều phối bằng Airflow

Cài Airflow 2.10.5 trong môi trường Python 3.11 riêng theo constraints chính thức
tại <https://airflow.apache.org/docs/apache-airflow/2.10.5/start.html>.
Khởi động từ thư mục repo bằng các lệnh sau. Shell của Airflow cần `kubectl`,
kubeconfig đúng context và hai biến môi trường dbt ở trên.

```bash
export AIRFLOW_HOME="$HOME/airflow-lakehouse"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export SPARK_DRIVER_NODE_ROLE=storage
airflow standalone
```

Mở Airflow tại localhost:8080 và trigger DAG `lakehouse_batch_sample`.
DAG chạy thủ công để nhóm kiểm tra từng bước. Tạm dừng các lần chạy thủ công
khác ghi chung bảng và checkpoint trong lúc DAG hoạt động.

## 4. Chạy toàn bộ dữ liệu giá ngày trên cụm K3s

Nạp giá ngày vào `s3://raw-zone/stock_prices_daily.parquet` qua MinIO port-forward
và chuẩn bị `data/raw/dim_symbol.csv`. Dùng đúng context K3s và chạy lần lượt:

```bash
bash analytics/benchmark.sh batch
bash analytics/benchmark.sh dbt
```

Nến phút thật lấy qua NiFi (xem `ingestion/README.md`) và nạp vào Iceberg bằng
`bash analytics/pipeline.sh stream`. Các job mở rộng chạy bằng
`bash analytics/pipeline.sh analytics|agg|ml|ts|graph|serve`; Redis và Grafana nằm ở
`deploy/k3s/serving`, Prometheus ở `deploy/k3s/monitoring`, sao lưu và kiểm tra khôi phục
bằng `bash scripts/backup-lakehouse.sh backup|restore-check`.

Theo dõi `df -h` trong VM và `kubectl -n lakehouse get pods -o wide`. Batch tự
tạm dừng Trino/NiFi để dành RAM; dbt bật lại Trino trên worker storage. Airflow
và OpenMetadata có thể demo sau khi hoàn tất.

Ghi vào báo cáo số input/accepted/table rows từ Spark, elapsed_seconds từng
Job, thời gian và kết quả dbt test, số node Trino, CPU/RAM theo node và phiên bản
từng thành phần. Giá ngày và nến phút đều là dữ liệu thật (nến phút lấy qua NiFi từ
endpoint công khai không chính thức).
Xem [hướng dẫn catalog](METADATA.md) để ingest metadata từ Trino vào một
instance OpenMetadata. Các bảng và lineage dbt có thể xem qua `dbt docs`
khi dùng cấu hình dbt chuẩn của repo với seed tương ứng.
