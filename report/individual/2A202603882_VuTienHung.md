# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Vũ Tiến Hùng
- MSSV: 2A202603882
- Lớp: L3B
- Repo bài nộp: <https://github.com/hungvueducation-hash/K5-L3L4-Track2-DAY18-VuTienHung-2A202603882-Data-Pipelines>
- Commit code và log được kiểm chứng: `fe0ca12be6c7e94fa9f7de0b3e7c35367d8cf2dc`
- Môi trường: Python 3.13.17, Windows, pytest 8.4.2

## 2. Tóm tắt cách làm

Pipeline mô phỏng bắt đầu từ thay đổi trong bảng vận đơn. Log-based CDC giữ lịch sử thay đổi, gồm cả delete và tombstone, còn batch chỉ đọc trạng thái hiện tại. Transactional outbox ghi vận đơn và sự kiện trong cùng transaction, sau đó router dùng `aggregateid` làm Kafka key để bảo toàn thứ tự theo vận đơn. Consumer ghi vào sink trước rồi mới commit offset, vì vậy khi crash trước commit thì các sự kiện được phát lại.

Tôi chạy bốn lượt đối chứng cho M3: merge không crash, merge có crash/replay, append không crash và append có crash/replay. Merge dùng khóa `shipment_id` cùng LSN để upsert idempotent nên kết quả replay khớp golden. Append ghi mù nên bốn sự kiện trước crash bị thêm lần nữa. Đây là mô phỏng cục bộ bằng SQLite và các lớp giả lập Kafka/WAL/Schema Registry, không thay thế vận hành Postgres, Kafka và Debezium thật.

## 3. Kết quả và bằng chứng

Code nằm tại [`../../lab/src/template.py`](../../lab/src/template.py). Log core nằm tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) với kết quả `10 passed`; log edge/FROZEN nằm tại [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) với kết quả `18 passed`. Chạy toàn bộ `lab/tests` cho kết quả `33 passed`.

### M1 — Delete Visibility

Lệnh kiểm tra: `.venv\Scripts\python.exe lab\tools\test_lab.py lab\tests\autograder -k m1 -q`.

Batch còn 9 vận đơn, không có `LX-DEL-001` và chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`, nên không thấy `DELIVERY_FAILED`. CDC ghi nhận chuỗi trạng thái `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, một sự kiện delete `op="d"` tại LSN 14 và một tombstone `value=None`.

### M2 — Transactional Outbox

Lệnh kiểm tra: `.venv\Scripts\python.exe lab\tools\test_lab.py lab\tests\autograder -k m2 -q`.

Nhánh thành công commit đồng thời một vận đơn và một outbox event. Khi tiêm lỗi sau khi ghi vận đơn nhưng trước outbox, context transaction rollback cả hai bảng nên không tạo orphan record. Router tạo topic `logix.outbox.event.Shipment`, dùng `aggregateid` làm key và giữ `event_id`, `event_type` trong headers; ba trạng thái của cùng vận đơn vào cùng partition và đúng thứ tự.

### M3 — Crash-and-Replay Proof

Lệnh kiểm tra: `.venv\Scripts\python.exe lab\tools\test_lab.py lab\tests\autograder -k m3 -q`.

| Lượt chạy | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge golden, không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append baseline, không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp hoàn toàn golden. Append baseline đã có 12 dòng vì lưu cả các lần cập nhật; crash/replay làm tăng riêng thêm 4 dòng, từ 12 lên 16. Vì vậy phần sai lệch do replay được tách khỏi bản chất lưu lịch sử của append sink.

### M4 — Replication Slot Hygiene

Lệnh kiểm tra: `.venv\Scripts\python.exe lab\tools\test_lab.py lab\tests\autograder -k m4 -q`.

Khi connector bị pause, 12 noise writes làm lag đạt 50.918 byte, vượt ngưỡng 32.768 byte và kích hoạt cảnh báo. Sau khi resume và phát heartbeat, lag về 0. Khi dừng dài hạn, drop slot rồi reclaim đưa retained WAL về 0 byte.

### M5 — Schema Evolution BACKWARD

Lệnh kiểm tra: `.venv\Scripts\python.exe lab\tools\test_lab.py lab\tests\autograder -k m5 -q`.

Schema v1 được đăng ký ở version 1. V2 thêm `cod_fee_vnd` có default nên tương thích và được đăng ký version 2. V3 bị từ chối vì `customs_clearance_code` là trường bắt buộc mới nhưng không có default. V4 bị từ chối vì đổi kiểu `cod_amount_vnd` từ `int` sang `string`. Hai schema lỗi không được đăng ký.

### Tham khảo Docker/dbt

Tôi không thực hiện phần tham khảo tùy chọn vì phần này không cộng điểm và không thuộc M1–M5 bắt buộc.

## 4. Quyết định kỹ thuật

Quyết định quan trọng là chỉ commit offset sau khi xử lý toàn bộ batch thành công. Đầu vào là các message chưa commit được sắp theo LSN; đầu ra là trạng thái sink và next offset của từng partition. Nếu crash trước commit, broker phát lại từ offset cũ. Cách này tạo at-least-once delivery, nên merge sink phải dùng `shipment_id` và LSN để upsert idempotent, đồng thời giữ delete watermark để sự kiện cũ không hồi sinh dòng đã xóa. Đánh đổi là có xử lý lặp và sink phải hỗ trợ idempotency; đổi lại không mất sự kiện khi consumer crash.

Trong production, transaction giữa sink và Kafka offset có thể cần Kafka transactions, two-phase coordination hoặc thiết kế idempotent tại sink. Engine của lab chỉ mô phỏng hành vi cần quan sát trong bộ nhớ.

## 5. Khó khăn và cách xử lý

Lỗi thực tế đầu tiên là Python hệ thống chưa có pytest (`No module named pytest`). Tôi tái hiện bằng lệnh test từ root repo, sau đó tạo `.venv`, cài đúng `lab/config/requirements.txt` và chạy lại. Core đạt `10 passed`, edge/FROZEN đạt `18 passed`, toàn bộ suite đạt `33 passed`.

Bẫy thứ hai là tombstone có `value=None`; nếu đọc `msg.value["op"]` ngay sẽ crash. Consumer kiểm tra tombstone trước, vẫn tăng số message đã xử lý và commit offset nhưng không ghi sink. Bẫy thứ ba là không được commit offset trong `finally`; offset chỉ được commit sau vòng lặp hoàn tất để lần chạy sau thực sự replay.

## 6. Tự đánh giá và sử dụng AI

- CP1: đạt — batch và CDC thể hiện đúng khác biệt delete/trạng thái trung gian.
- CP2: đạt — transaction rollback đúng và routing theo aggregate key.
- CP3: đạt — merge khớp golden, append tăng đúng 4 dòng sau replay.
- CP4: đạt — phát hiện WAL lag và phục hồi về 0.
- CP5: đạt — chấp nhận v1/v2, từ chối v3/v4 đúng trường và lý do.

Tôi sử dụng Codex theo sự cho phép của giảng viên để hỗ trợ triển khai code, soạn báo cáo và chạy lệnh kiểm tra. Kết quả được tự kiểm chứng bằng checker FROZEN (`17/17` file khớp), pytest core, pytest edge và toàn bộ test suite; không sửa engine, test, raw-data hoặc manifest checksum. Khi vấn đáp, tôi cần tự giải thích lại cơ chế transaction, offset commit, replay, idempotency, heartbeat và schema compatibility.

## 7. Tài liệu tham khảo

- Tài liệu được cấp trong repo: `README.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md` và `docs/SUBMISSION.md`.
- Không sử dụng dữ liệu hoặc mã nguồn ngoài repo cho phần core.
