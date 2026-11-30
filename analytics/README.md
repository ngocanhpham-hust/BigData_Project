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

## 4. Benchmark toàn bộ dữ liệu trên ba Mac

Nạp giá ngày vào `s3://raw-zone/stock_prices_daily.parquet` qua MinIO port-forward
và chuẩn bị `data/raw/dim_symbol.csv`. Đặt Parquet 30 triệu nến ở MacBook Pro
hoặc ở máy gọi lệnh publish. Hai file đã đo chiếm khoảng 258 MiB; broker sẽ ghi
dữ liệu JSON và Iceberg ghi thêm raw, minute, snapshots, checkpoint và marts.
Dùng đúng context K3s và chạy lần lượt:

```bash
bash analytics/benchmark.sh batch
bash analytics/benchmark.sh publish full01 data/raw/synthetic/minute_bars_2026.parquet
bash analytics/benchmark.sh stream full01
bash analytics/benchmark.sh dbt
```

Benchmark giữ đủ 30 triệu message trong một topic riêng có một partition;
replay được sắp theo ngày và timestamp, phát theo lô và nén LZ4. Stream
giới hạn Kafka ở 100.000 offset mỗi micro-batch, giới hạn lượt đọc raw Iceberg
và chạy state store RocksDB có giới hạn RAM. Dùng tên run mới khi phát lại;
khi chỉ cần chạy lại Spark, dùng lại cùng run để giữ checkpoint và bảng.
Lệnh kiểm tra yêu cầu chính xác 30 triệu dòng ở Kafka, raw và minute.
Namespace của lần chạy mẫu trên là `iceberg.stock_benchmark_full01`.

Chỉ giữ một benchmark lớn trên cụm khi đĩa còn sát. Giữ topic cho đến khi
kiểm tra xong; retention không tự hết hạn trên topic benchmark. Theo dõi
`df -h` trên host và guest, cùng `kubectl -n lakehouse get pods -o wide`.
Batch và stream tự tạm dừng Trino/NiFi để dành RAM; dbt bật lại Trino trên
worker storage. Airflow và OpenMetadata có thể demo sau khi hoàn tất benchmark.

Chạy các lệnh benchmark trên môi trường bàn giao với dữ liệu giá ngày đầy đủ.
Ghi vào báo cáo số input/accepted/table rows từ Spark, elapsed_seconds từng
Job, thời gian và kết quả dbt test, số node Trino, CPU/RAM theo node và phiên bản
từng thành phần. Ghi chú giá ngày là dữ liệu thật và nến phút là mô phỏng.
Xem [hướng dẫn catalog](METADATA.md) để ingest metadata từ Trino vào một
instance OpenMetadata. Các bảng và lineage dbt có thể xem qua `dbt docs`
khi dùng cấu hình dbt chuẩn của repo với seed tương ứng.
