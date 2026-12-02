# Báo cáo cá nhân — Lab 18: Data Pipelines

> Bản nháp do Codex hỗ trợ tạo từ code và lệnh chạy thật trong repo. Sinh viên cần tự đọc, kiểm chứng và diễn đạt lại trước khi nộp theo `docs/RULES.md`.

## 1. Thông tin

- Họ và tên: Nguyễn Nho Trọng
- MSSV: 2A202603666
- Lớp: K5, L3/L4, Track 2
- Repo bài nộp: https://github.com/trongbipbip/K5-L3L4-Track2-DAY18-NguyenNhoTrong-2A202603666-Data-Pipelines
- Commit code cục bộ: `1b15916` (`Implement Lab 18 checkpoints CP1-CP5`). Commit được nộp: chưa xác định vì chưa push hoặc gửi link LMS.
- Môi trường đã kiểm tra: Python 3.12.10, Windows 11 (build 26200), pytest 8.4.2 theo `lab/config/requirements.txt`.

## 2. Tóm tắt cách làm

Code ở [`lab/src/template.py`](../../lab/src/template.py) thực hiện năm mốc: đối chiếu batch với CDC, ghi đơn hàng và outbox trong cùng transaction, tiêu thụ CDC vào sink theo ngữ nghĩa at-least-once, đo WAL retention của replication slot và kiểm tra schema BACKWARD. Engine dùng SQLite và broker/registry cục bộ để mô phỏng; kết quả không chứng minh hệ thống Postgres, Debezium, Kafka hay Schema Registry thật đã được triển khai.

Ở M3, bốn lượt đối chứng dùng broker và sink mới cho từng trường hợp: merge không crash, merge crash rồi replay, append không crash và append crash rồi replay. Consumer chỉ commit offset sau khi hoàn thành batch. Khi crash sau 4 thông điệp, dữ liệu đã ghi vào sink nhưng offset chưa commit, nên bốn thông điệp đầu được đọc lại.

## 3. Kết quả và bằng chứng

- Kiểm tra file khóa: `python lab/tools/check_frozen.py` báo `FROZEN OK: 17/17 protected files match`.
- Core: [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) ghi `10 passed`, exit code 0.
- Biên và FROZEN: [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) ghi `18 passed`, exit code 0.
- Số liệu chi tiết: [`lab/results/checkpoint-metrics.json`](../../lab/results/checkpoint-metrics.json).

### M1 — Delete Visibility

`run_delete_visibility_drill` nạp 10 vận đơn, cập nhật `LX-HOP-001` qua `IN_TRANSIT`, `DELIVERY_FAILED`, `COD_COLLECTED` rồi xóa cứng `LX-DEL-001`. Batch còn 9 vận đơn; không thấy bản ghi đã xóa hoặc trạng thái lỗi trung gian. CDC có một sự kiện delete, một tombstone và đủ bốn trạng thái của `LX-HOP-001` kể cả trạng thái ban đầu `CREATED`. Lệnh kiểm tra riêng `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` đạt 2/2.

### M2 — Transactional Outbox

`write_order_and_outbox_atomic` dùng `with db.transaction()` bao cả ghi shipment và outbox. Khi tiêm lỗi sau lần ghi đầu, exception làm rollback nên hai bảng đều rỗng. `route_outbox_event` lấy topic từ `aggregatetype`, key từ `aggregateid`, parse payload JSON và gắn headers `event_id`, `event_type`. Lệnh kiểm tra riêng `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` đạt 3/3.

### M3 — Crash-and-Replay Proof

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge khớp golden ở cả ba phép đo. Append đã khác merge ngay cả khi không crash vì giữ lịch sử cập nhật và không xóa dòng cũ. Riêng replay làm append tăng thêm **4 dòng và 3.050.000 VND** so với append không crash. Lệnh M3 đạt 2/2; test biên còn kiểm tra tombstone, LSN cũ và các vị trí crash khác.

### M4 — Replication Slot Hygiene

Khi connector tạm dừng và nguồn tạo 12 sự kiện nhiễu, lag đo được **50.918 byte**, vượt ngưỡng 32.768 byte. Sau khi resume và emit heartbeat, lag bằng 0. Sau khi drop slot và reclaim WAL, số byte còn giữ bằng 0. Lệnh M4 đạt 1/1. Drop slot chỉ phù hợp khi không cần giữ lại luồng CDC đó.

### M5 — Schema Evolution BACKWARD

Registry chấp nhận v1 (version 1) và v2 có trường mới kèm default (version 2). v3 bị từ chối vì `customs_clearance_code` là trường bắt buộc mới không có default. v4 bị từ chối vì `cod_amount_vnd` đổi type từ `int` sang `string`; version đăng ký vẫn là 2. Lệnh M5 đạt 2/2. Đây chỉ là tập quy tắc BACKWARD rút gọn của lab.

### Tham khảo Docker/dbt

Chưa thực hiện phần S1 tùy chọn; phần này không cộng điểm.

## 4. Quyết định kỹ thuật

Ở M3, sink được ghi trước khi commit offset; chỉ commit sau khi cả batch xử lý xong. Cách này tái hiện at-least-once: crash có thể khiến một số thông điệp chạy lại. Merge theo `shipment_id` và LSN giữ kết quả ổn định khi replay, trong khi append chỉ thêm dòng nên số dòng và COD tăng. Mô phỏng này không thay thế kiểm chứng transaction, partition và vận hành trên hạ tầng thật.

## 5. Khó khăn và cách xử lý

Lượt đầu chạy `test_edge_cases.py` cùng `test_frozen.py` gặp `PermissionError: [WinError 5]` tại thư mục tạm mặc định `C:\Users\Dell\AppData\Local\Temp\pytest-of-Dell`. Log gốc được giữ ở [`lab/results/pytest-edge-first-run.txt`](../../lab/results/pytest-edge-first-run.txt): 6 test đạt, 12 lỗi ở bước setup. Đặt `TMP` và `TEMP` sang thư mục tạm trong workspace rồi chạy lại cùng bộ test; kết quả 18/18 đạt. Không sửa engine, test, dữ liệu hoặc manifest.

## 6. Tự đánh giá và sử dụng AI

Theo kiểm thử cục bộ, M1–M5 đáp ứng các điều kiện kỹ thuật trong `docs/RUBRIC.md`, trong đó M3 đạt cả hai tiêu chí crash/replay. Điểm chính thức và khả năng giải thích khi vấn đáp do TA đánh giá; các log tự kiểm không phải điểm chấm.

Codex đã hỗ trợ viết code trong `template.py`, chạy lệnh kiểm chứng và tạo bản nháp báo cáo này. Sinh viên cần kiểm tra lại số liệu, chỉnh lời giải thích theo hiểu biết của mình và khai rõ cách dùng AI khi nộp.

## 7. Tài liệu tham khảo

- `docs/CHECKPOINTS.md`, `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md` trong repo.
- Không dùng nguồn dữ liệu bên ngoài cho phần core.
