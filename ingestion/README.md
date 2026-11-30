# Kafka và NiFi

Sau gói hạ tầng, chọn đúng context với `kubectl config use-context CONTEXT` rồi
chạy `bash ingestion/kafka.sh apply`. Broker KRaft có PVC, chạy trên worker
storage và công bố `kafka-service:9092` trong namespace lakehouse.
`bash ingestion/kafka.sh describe` kiểm tra ba partition. Cụm demo có một
broker và replication factor 1.

## Phát dữ liệu mẫu

Cài pandas và pyarrow vào môi trường Python của người vận hành. Chạy
`bash ingestion/kafka.sh publish` để phát dữ liệu mẫu qua console producer
trong pod. Có thể truyền một file Parquet hoặc CSV. Parquet được đọc theo từng
ngày, sắp xếp theo timestamp rồi phát theo lô nhỏ. Tệp CSV dành cho dữ liệu mẫu.
Kafka dùng nén LZ4 khi replay. `bash ingestion/kafka.sh count` đọc chênh lệch
offset đầu/cuối để kiểm tra số message còn giữ trong topic.

Key là `symbol`; value gồm `symbol, ts, open, high, low, close, volume, source`.
Thời gian không kèm offset được Spark đọc theo Asia/Ho_Chi_Minh.

Khi chạy dữ liệu lịch sử đầy đủ, dùng topic benchmark mới với
`KAFKA_PARTITIONS=1` để giữ thứ tự thời gian ngay cả khi Spark đọc theo
micro-batch. Các luồng demo thông thường dùng topic ba partition.
Xem `analytics/README.md` sau khi ghép gói analytics.

## Luồng NiFi API

1. Tạo Secret `nifi-login` trong namespace lakehouse với hai khóa
   `SINGLE_USER_CREDENTIALS_USERNAME` và `SINGLE_USER_CREDENTIALS_PASSWORD`.
   Mật khẩu phải có ít nhất 12 ký tự. Áp dụng `kubectl apply -f ingestion/nifi.yaml`.
2. Dùng `kubectl -n lakehouse port-forward svc/nifi 8443:8443`. Cấu hình chứng chỉ
   tin cậy cho hostname dùng truy cập NiFi nếu môi trường yêu cầu. Mở UI NiFi.
3. Tạo `InvokeHTTP` GET với URL API chuẩn hóa đã được nhóm xác nhận. Body phải
   là một object theo schema replay hoặc một mảng các object đó. Với mảng,
   nối quan hệ Response sang `SplitJson` dùng JSONPath `$[*]`, rồi lấy quan hệ
   split. Với một object, nối trực tiếp từ Response.
4. Nối tới `EvaluateJsonPath`, đích flowfile-attribute, thêm thuộc tính
   `symbol` có giá trị `$.symbol`. Nối matched tới `PublishKafka_2_6` với
   bootstrap `kafka-service:9092`, topic `stock-quotes`, key `${symbol}` và
   Delivery Guarantee `Guarantee Replicated Delivery`. Giữ các quan hệ lỗi
   trong hàng đợi kiểm tra. Bật flow sau khi các processor hợp lệ.
5. Với API chưa sẵn sàng, dùng `GenerateFlowFile` và dán một JSON xuất từ
   `python3 ingestion/kafka_records.py data/sample/minute_bars_sample.csv --limit 1`
   sau khi bỏ key và tab đầu dòng. Dùng Run Once để phát đúng một nến.

NiFi lưu cấu hình flow trên PVC. API và thông tin đăng nhập được cung cấp tại
môi trường chạy. Gói này chưa có endpoint thị trường do nhóm cấp.
