# Bằng chứng nghiệm thu

Chạy thật từ 2026-12-02 đến 2026-12-04 trên cụm K3s v1.30.14 gồm ba VM Ubuntu (UTM). Mã nguồn tại
nhánh `chore/repo-hygiene-tests`. Chưa merge vào `main`.

Nguồn và tính chất dữ liệu, tách bạch:

| Dữ liệu | Tính chất |
|---|---|
| Giá ngày, 4.048.907 dòng, 1.519 mã | Do nhóm crawl ngày 21/10, chưa xác minh được nguồn gốc |
| Nến phút thật, 3.394 nến, 5 mã (FPT, HPG, SSI, VCB, VNM) | Lấy qua NiFi từ endpoint chart công khai của VNDirect (không chính thức, chỉ dùng cho demo), 5 ngày giao dịch gần nhất |

| Hạng mục | Kết quả cụm thật | Trạng thái |
|---|---|---|
| K3s ba VM | `lakehouse-master` (4 CPU, 1,6 GB RAM, taint control-plane); `lakehouse-storage` (4 CPU, 7 GB, label storage); `lakehouse-compute` (6 CPU, 5 GB, label compute). Cả ba Ready. Master chạy trên MacBook Air, hai worker chạy trên MacBook Pro | Đạt |
| Storage | MinIO, PostgreSQL, Kafka, NiFi và Trino coordinator chạy trên worker storage. Bucket `raw-zone`, `cleansed-zone`, `curated-zone`. PVC `minio-pvc`, `postgres-pvc`, `kafka-data` (10 GiB mỗi PVC) đều Bound | Đạt |
| Batch (mẫu) | 100 dòng mẫu, 100 dòng nhận, 100 dòng tại Trino; verify PASS | Đạt |
| dbt | Seed 1/1, model 9/9, test 24/24, kiểm tra lại cuối cùng vẫn đạt. Lần chạy nguội (Trino vừa khởi động): seed 27 s, model 53 s, test 31 s, tổng khoảng 110 s; lần chạy kiểm tra cuối khi Trino đã ấm: seed 14 s, model 32 s, test 18 s; một lần chạy ấm trước đó: seed 6,75 s, model 22,2 s, test 7,8 s. `mart_ma_latest` có 1.507 mã; `mart_liquidity_sector_monthly` có 3.137 dòng theo ngành và tháng | Đạt |
| Kafka/Spark (mẫu) | 100 dòng raw, 100 dòng minute; verify PASS | Đạt |
| NiFi/API | Luồng NiFi (dựng và chạy lại bằng `ingestion/nifi_flow.py`, đang chạy định kỳ mỗi 10 phút, mỗi lần lấy 15 phút gần nhất, bỏ qua khi sàn đóng cửa) gồm 7 processor trong group `real-minute-quotes`: `GenerateFlowFile` (danh sách mã) → `SplitText` → `ExtractText` → `UpdateAttribute` (cửa sổ 5 ngày) → `InvokeHTTP` → `ExecuteScript` (đổi mảng t/o/h/l/c/v thành từng nến JSON, giờ Asia/Ho_Chi_Minh) → `PublishKafka` vào topic `stock-quotes-real`. Kafka nhận 3.394 message; Spark nạp `quotes_raw` 3.394 và `stock_quotes_minute` 3.394 dòng (namespace `stock_real`), verify PASS. Lần chạy cuối (02/12/2026, sau 13:00 khi sàn mở lại) luồng tự lấy thêm 20 nến mới (Kafka tăng từ 3.374 lên 3.394), Spark nạp thêm đúng 20 dòng, raw = minute = 3.394. Chạy lại khi không có dữ liệu mới mất khoảng 17 s và số dòng không đổi (không tạo trùng). Trên 5 mã, mỗi mã khoảng 676 nến, từ 2026-11-27 11:15 đến 2026-12-02 11:13 (giờ Việt Nam). Không có nến sai (`high < low` hoặc giá <= 0). Đối chiếu 2 nến đầu với API gốc, khớp. API ban đầu trả 403 với User-Agent mặc định của NiFi; đã đặt User-Agent mô tả trung thực (không giả trình duyệt) và API trả bình thường | Đạt |
| Airflow | DAG `lakehouse_batch_sample` có bốn task: `land_sample` 18 s, `spark_batch` 28 s (verify 22 s), `trino_dbt`, `iceberg_maintenance` 25 s. Lần chạy cuối cả bốn thành công, tổng 2 phút 38 s (`airflow dags test`, chạy trên host, chưa qua scheduler). Lịch sử có 3 lần chạy: 2 lần lỗi ở `trino_dbt` do dim mẫu 5 mã không khớp bảng nguồn đầy đủ (test `relationships`, 2.632.116 dòng), và 1 lần thành công khi dùng dim đầy đủ qua `DIM_SYMBOL_CSV`. Trên cụm chỉ có dữ liệu mẫu, DAG chạy với dim mẫu như mặc định | Đạt (có điều kiện) |
| Catalog | OpenMetadata 1.12.15 (Docker, máy Pro) đã nhận 27 bảng từ Trino (3 bảng `stock`, 10 `analytics`, 10 `analytics_sample`, 2 `stock_real`, 2 `stock_benchmark_peak01`), 0 lỗi. Lineage dbt có 11 cạnh từ `stock_prices_daily` qua `stg_stock_prices` tới fact và mart, kèm 24 test case, trong đó 23 có kết quả Success. Test `relationships` đã đạt trong `dbt test` nhưng OpenMetadata không gắn kết quả cho test có tên bị rút gọn kèm mã băm (giới hạn của bộ đọc dbt) | Đạt (còn 1 test chưa hiện kết quả) |
| Giá ngày đầy đủ | 4.048.907 dòng đầu vào, 2.649.309 dòng hợp lệ, 1.399.598 dòng bị loại: 1.399.274 dòng `volume = 0` (ngày không giao dịch, 99,98%), 317 dòng high/low không nhất quán, 7 dòng giá điều chỉnh không hợp lệ, 0 dòng trùng khóa (phân tích bằng `etl/analyze_rejects.py`, tổng hợp lệ khớp Spark). Tỷ lệ `volume = 0`: HOSE 6,1%, HNX 29,2%, UPCoM 56,5%. Trino đếm 2.649.309 dòng ở bảng nguồn và cả `fact_stock_price`. Batch 52–59 s, verify 20 s | Đạt |
| Bảo trì Iceberg | Task cuối của DAG: gộp file nhỏ, hết hạn snapshot, xóa file mồ côi; khoảng 25 s | Đạt |
| Spark phân tích nâng cao | `analytics_job.py` chạy một lần: 43 s, 682.006 dòng `spark_price_signals` (từ 2024-01-01), 34 dòng `spark_exchange_monthly`. Kế hoạch có BroadcastHashJoin và SortMergeJoin, bộ lọc ngày được đẩy xuống Iceberg, Trino đọc được cả hai bảng | Đạt |
| MLlib | `ml_job.py` 118 s: KMeans k=4 trên 1.364 mã, silhouette 0,5398; LogisticRegression hướng giá hôm sau, chia theo ngày, AUC 0,5794, độ chính xác 0,6527 so với 0,6551 của dự đoán lớp đa số (không vượt baseline) | Đạt |
| Giám sát | Prometheus v2.53.2 và node-exporter v1.8.2 chạy, 6 target đều lên; luật cảnh báo đĩa trên 80% và RAM trên 90%; dashboard Grafana `lakehouse-monitoring` (ảnh `lakehouse-screenshots/15-grafana-monitoring-dashboard.png`). Cảnh báo `NodeDiskAbove80` đã bật một lần (đĩa node storage 80% rồi 83%, xem dòng dọn đĩa) và đã tắt sau khi dọn. Không có Alertmanager | Đạt |
| Tinh chỉnh Spark | `VARIANT=tuned` (split 16 MB, cache kết quả dùng chung) so với mặc định, mỗi loại 3 lần xen kẽ: 31,5/29,8/31,8 s và 36,2/31,1/37,0 s; trung vị 31,5 so với 36,2 (nhanh hơn khoảng 13%, tuned nhanh hơn ở cả 3 cặp). Hai thay đổi làm cùng lúc, chưa tách riêng đóng góp | Đạt |
| Tổng hợp nâng cao (`agg_job.py`) | Unpivot khớp nguồn (102 dòng, sai khác 0); max drawdown bằng hàm gộp tự viết cho 1.484 mã, khớp cách tính bằng window (sai khác 0); bucketing Iceberg `bucket(16, symbol)`: truy vấn một mã 0,301 s và 1 task so với 1,249 s và 5 task khi phân vùng theo năm. Chưa đo truy vấn theo khoảng ngày | Đạt |
| Chuỗi thời gian (`ts_job.py`) | Tự tương quan lợi suất lag 1 là -0,119, lợi suất tuyệt đối 0,40 đến 0,28 (biến động tụ lại). Dự báo biến động 5 ngày: RMSE 0,01964 so với 0,02072 (naive 20 ngày) và 0,02451 (naive 5 ngày), thấp hơn 5,2% và 19,9% | Đạt |
| Đồ thị (`graph_job.py`, GraphFrames 0.10.1) | Mạng tương quan 150 mã, 811 cạnh (ρ ≥ 0,5): 42 thành phần liên thông (lớn nhất 102), PageRank cao nhất VPB, VND, VIX; 39,0% cạnh nối cùng ngành so với 9,8% ngẫu nhiên | Đạt |
| Thử lại tự động | `backoffLimit` 2 cho Job Spark. Giết pod driver giữa chừng job `analytics`: pod mới chạy xong, 1 pod lỗi và 1 thành công, 682.006 dòng | Đạt |
| Exactly-once vào Iceberg | Topic tạm 5.000 nến duy nhất, giết driver khi mới ghi 1.000 dòng raw và 500 dòng minute: cuối cùng 5.000 dòng, 5.000 khóa duy nhất, 50 mã, tổng khối lượng 5.247.500 khớp, offset Kafka 0 đến 4.999 mỗi offset một lần. Dữ liệu tạm đã xóa | Đạt |
| Lỗi giữa batch (Redis) | Tiêm lỗi sau khi ghi Redis ở batch 4, trước khi commit: pod đầu lỗi, pod thử lại chỉ phát lại batch 4; cửa sổ mới nhất đúng (10 nến, trung bình 194,5), không đếm đôi. Dữ liệu tạm đã xóa | Đạt |
| Sao lưu và khôi phục (`scripts/backup-lakehouse.sh`) | Job trên VM master (máy Air): pg_dump hai CSDL cùng bản sao raw, curated và warehouse không kèm dữ liệu benchmark: 400 tệp, 846 MB. Khôi phục kiểm tra: `iceberg_tables` 33 và 33 dòng, `namespace_properties` 10 và 10; raw-zone khớp (4 đối tượng, 84.825.836 byte); warehouse/stock khớp 247 tệp, 346.752.969 byte (17 đối tượng chênh lệch là thư mục giả cỡ 0). Chưa diễn tập dựng lại toàn cụm, sao lưu chạy tay | Đạt (một phần) |
| Dọn đĩa node storage | Đĩa lên 83%, cảnh báo bật. Nguyên nhân: Job Spark đã xong giữ lớp image cũ (containerd 14 GB), một topic Kafka dữ liệu thử 4,6 GB. Xóa các Job đã xong, dọn image không dùng, xóa topic, `ttlSecondsAfterFinished` còn 3600. Đĩa còn 68%, cảnh báo tắt | Đạt |
| NoSQL (Redis) | `serve_redis.py` (update mode, watermark) chạy một lần: 33 s, 255 cửa sổ ở micro-batch đầu, Redis có 5 mã, 11 khóa, khoảng 1 MB. Giờ trong Redis là UTC |Thử chạy liên tục trên topic demo tổng hợp (2 mã): cập nhật liên tục, khởi động lại với cùng checkpoint không phát lại và khôi phục trạng thái (10 thành 15 nến, trung bình 107), nến muộn trong watermark vẫn tính, chế độ complete ghi đủ 3 cửa sổ. Phát hiện và sửa lỗi cửa sổ cũ ghi đè cửa sổ mới. Dữ liệu demo đã xóa. Chưa kiểm tra exactly-once khi lỗi giữa batch | Đạt |
| Dashboard Grafana | Grafana 11.2.0 với plugin Redis và Trino; hai datasource báo OK, dashboard `lakehouse-serving` nạp được, cả 4 panel trả dữ liệu qua API (Redis 2 panel, Trino 57 và 24 dòng). Đã chụp ảnh dashboard (`lakehouse-screenshots/14-grafana-serving-dashboard.png`) | Đạt |
| Tài nguyên | Đỉnh RAM/CPU theo pha (xem bảng dưới), đo bằng `kubectl top` mỗi 3–5 giây | Đạt |

## Đỉnh tài nguyên theo pha

| Pha | Thời gian | master | storage | compute |
|---|---|---|---|---|
| batch 4,05 triệu dòng | 59 s (Spark job) | 140m, 599 MiB | 1.516m, 3.071 MiB | 1.600m, 3.209 MiB |
| dbt đầy đủ | khoảng 110 s | 177m, 617 MiB | 1.032m, 2.591 MiB | 3.679m, 3.227 MiB |

Mỗi ô ghi CPU đỉnh (đơn vị milli-core) và RAM đỉnh. Pha batch được đo khi Trino chưa
tạm dừng hẳn nên RAM đỉnh gồm cả Trino. Trong pha dbt, Trino worker đỉnh 3.122m CPU và 2.681 MiB RAM, coordinator
đỉnh 808m CPU và 1.077 MiB RAM. Đỉnh RAM cao nhất toàn cụm là 3.227 MiB trên `compute`
(5 GB RAM).

Đĩa VM: 30 GB mỗi node (`compute` 23 GB); đĩa `storage` sau đó được mở rộng thêm 8 GB lên 38 GB.

## Phiên bản

K3s v1.30.14, Spark 3.5.1, Iceberg 1.5.2, Trino 483, dbt-core 1.9.8 với dbt-trino 1.9.3,
Kafka 3.7.0 (KRaft, một broker), PostgreSQL 16, MinIO RELEASE.2024-06-13 (build từ nguồn),
NiFi 1.28.1, Airflow 2.10.5, OpenMetadata 1.12.15, Redis 7.2, Grafana 11.2.0, Prometheus 2.53.2,
node-exporter 1.8.2, GraphFrames 0.10.1.

## Sự cố gặp phải và cách xử lý

- Trino worker bị OOMKilled khi chạy dbt trên dữ liệu đầy đủ với giới hạn 1,5 GB. Đã chuyển worker sang `compute`, heap 2 GB, giới hạn pod 3 GB.
- Trino không liệt kê được bảng Iceberg do schema JDBC catalog; đã đặt `schema-version=V1`.
- Băng thông LAN giữa các máy chỉ khoảng 0,5–0,9 MB/s nên image được build ngay trong VM, và dữ liệu Kafka được phát từ bên trong VM storage.
- **Đĩa node storage (30 GB) quá nhỏ khi dữ liệu thử và image dồn lại.** Khi đĩa chạm khoảng 85–97%, kubelet báo `DiskPressure`, đuổi pod Trino coordinator (4 lần `Evicted`) và dọn các image không dùng (Trino, NiFi, Spark), khiến pod phải kéo lại image qua mạng chậm. Cách xử lý: chép image giữa hai VM qua `ctr images export | import` (khoảng 30 s thay vì hơn 40 phút), và xóa các bảng thử trùng lặp để lấy lại khoảng 1,6 GB. Đĩa sau đó ổn định ở khoảng 80%. Khuyến nghị cấp đĩa lớn hơn cho node storage.
- Manifest `ingestion/nifi.yaml` không dùng được với `kubectl port-forward` như README mô tả, vì NiFi chỉ lắng nghe trên IP của pod. Đã thêm biến `NIFI_WEB_HTTPS_HOST=0.0.0.0`.
- Khi dựng NiFi cần forward đúng cổng 8443, vì NiFi từ chối các header host khác.

## Chưa làm hoặc hạn chế

- Ảnh chụp màn hình do nhóm tạo để đưa vào báo cáo và slide.
- Luồng NiFi được dựng bằng script `ingestion/nifi_flow.py` qua REST API, chưa có tệp xuất luồng của NiFi.
- Chỉ quan sát được NiFi lấy dữ liệu mới trong một chu kỳ ngắn sau 13:00 (20 nến). Chưa theo dõi liên tục cả phiên giao dịch.
- Nguồn nến phút thật là endpoint công khai không chính thức, có thể bị đổi hoặc chặn.
- Sức chứa chỉ được kiểm chứng ở 4,05 triệu dòng giá ngày và 5 mã nến phút, chưa có stress test vượt mức đó; topic nến phút chỉ có 1 partition.
- Job `serve` (Redis) chạy liên tục chỉ trên topic tổng hợp tạm, vì sàn đóng cửa lúc thử; Grafana dùng mật khẩu demo và dashboard mới có ảnh chụp, chưa có giai đoạn theo dõi.
- Sao lưu chạy tay, kho đối tượng không có bản sao; chưa diễn tập dựng lại cả cụm từ bản sao lưu. Retry của Airflow đã cấu hình nhưng chưa gây lỗi để thử.
- Không có Alertmanager (cảnh báo chỉ hiện trên Prometheus và dashboard); chưa mã hóa đường truyền, audit log và phân quyền theo người dùng.
- Mô hình dự đoán chiều giá không vượt dự đoán lớp đa số (chỉ minh họa MLlib); ngưỡng tương quan 0,5 của mạng đồ thị chọn một lần, chưa tinh chỉnh.

Giữ địa chỉ riêng, token, kubeconfig và thông tin đăng nhập ở ngoài bộ bàn giao.
