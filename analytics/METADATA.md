# Catalog và lineage

Chạy phần catalog sau khi batch/dbt hoạt động. OpenMetadata có thể đặt trên
môi trường riêng để dành RAM trên hai worker cho Spark và Trino. Dựng server
và search backend bằng Helm theo hướng dẫn
<https://github.com/open-metadata/openmetadata-helm-charts>; khi dùng cụm riêng,
bản Docker quickstart cũng là lựa chọn cho demo
<https://docs.open-metadata.org/v1.12.x/quick-start/local-docker-deployment>.
Chọn backend tương thích với phiên bản OpenMetadata và chạy theo đợt nếu thiếu RAM.

Để đưa metadata từ Trino vào catalog:

1. Cài `openmetadata-ingestion[trino]` cùng phiên bản với server trong virtualenv
   riêng. Mở `kubectl -n lakehouse port-forward svc/trino-coordinator 18080:8080`
   trên máy chạy công cụ ingest.
2. Chép `openmetadata-trino.example.yml` vào một file ngoài repo. Đổi URL server
   nếu cần, rồi điền token của ingestion bot vào bản chạy local.
3. Chạy `metadata ingest -c /duong/dan/trino.yml`. Kiểm tra service
   `lakehouse-trino` có các bảng trong hai schema `iceberg.stock` và
   `iceberg.analytics`.
4. Chạy workflow lineage theo
   <https://docs.open-metadata.org/v1.12.x/connectors/database/trino/yaml>
   sau khi đã chạy truy vấn demo. Kiểm tra các cạnh thực tế trong giao diện và
   lưu ảnh dùng cho báo cáo. Dùng dbt manifest/catalog cho lineage từ model
   nếu lịch sử truy vấn Trino không bao phủ đủ các phép biến đổi.
