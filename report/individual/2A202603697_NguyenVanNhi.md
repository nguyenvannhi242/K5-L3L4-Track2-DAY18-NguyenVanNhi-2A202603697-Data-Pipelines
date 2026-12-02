# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Văn Nhi
- MSSV: 2A202603697
- Lớp: K5 · L3/L4 · Track2 · Day18
- Repo bài nộp: https://github.com/nguyenvannhi242/K5-L3L4-Track2-DAY18-NguyenVanNhi-2A202603697-Data-Pipelines
- Commit được nộp: commit cuối cùng (HEAD) của nhánh `main` tại thời điểm nộp link LMS. Code chốt ở `7138b7a` (CP5), log tự kiểm ở `b98d002`; các commit sau đó chỉ sửa báo cáo. Các commit theo checkpoint ở bảng mục 3.
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.2, Windows 11 Home (10.0.26200), pytest 8.4.2

## 2. Tóm tắt cách làm

Luồng dữ liệu của bài: bảng nguồn `cod_shipments` (SQLite giả lập Postgres) ghi mọi thay đổi vào `wal_log`; replication slot đọc WAL thành envelope Debezium (`op`, `before`, `after`, `lsn`) kèm tombstone khi xóa. Ở phía ghi, đơn hàng và sự kiện outbox được ghi trong cùng một transaction, rồi được định tuyến sang topic Kafka cục bộ với key là `aggregateid`. Consumer đọc topic theo thứ tự LSN, ghi vào sink (merge hoặc append) **trước** khi commit offset, tức at-least-once.

Đã hoàn thành CP0–CP5, mỗi checkpoint một commit. M3 chạy bốn lượt đối chứng (merge không crash, merge có replay, append không crash, append có replay) trên `lab/raw-data/logix_cod_events.jsonl`.

Giới hạn mô phỏng: WAL, replication slot, Kafka và Schema Registry đều là mô phỏng trong bộ nhớ (SQLite + Python), không có network, không có rebalance consumer group, không có retention thật của Kafka. Kích thước WAL tính bằng độ dài JSON + 128 byte, không phải byte WAL thật của Postgres. Bộ kiểm BACKWARD chỉ có hai quy tắc giản lược (trường mới bắt buộc không default, đổi type), không phải toàn bộ quy tắc Avro.

## 3. Kết quả và bằng chứng

Code: `lab/src/template.py`. Log: thư mục `lab/results`.

| CP | Commit | Lệnh kiểm tra | Log | Kết quả |
| --- | --- | --- | --- | --- |
| CP0 | `d5c10d7` | `python lab/tools/check_frozen.py`, `python lab/src/template.py` | — | FROZEN OK 17/17; smoke không crash; 10 test autograder fail (đúng như starter) |
| CP1 | `c6cc138` | `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` | [cp1-m1.txt](../../lab/results/cp1-m1.txt) | 2 passed |
| CP2 | `4ba8ede` | `... -k m2 -v` | [cp2-m2.txt](../../lab/results/cp2-m2.txt) | 3 passed |
| CP3 | `ed46401` | `... -k m3 -v` | [cp3-m3.txt](../../lab/results/cp3-m3.txt), [cp3-m3-metrics.json](../../lab/results/cp3-m3-metrics.json) | 2 passed |
| CP4 | `53a84fa` | `... -k m4 -v` | [cp4-m4.txt](../../lab/results/cp4-m4.txt) | 1 passed |
| CP5 | `7138b7a` | `... -k m5 -v` | [cp5-m5.txt](../../lab/results/cp5-m5.txt) | 2 passed |
| Tự kiểm | commit cuối | autograder; edge + frozen | [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt) | 10 passed; 18 passed |

### M1 — Delete Visibility

Cách làm: nạp 10 vận đơn seed, tạo slot `logix_m1_slot` tại LSN 0, cập nhật `LX-HOP-001` qua IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED, rồi hard-delete `LX-DEL-001`. Sau đó so sánh `extract_nightly_batch()` với `read_cdc_events(..., include_tombstones=True)`.

Kết quả chạy thật:

- Batch trả về 9 vận đơn, không có `LX-DEL-001` (`batch_saw_delete=False`) và không có dòng nào ở trạng thái DELIVERY_FAILED (`batch_saw_intermediate_failed=False`) — batch chỉ thấy trạng thái cuối cùng.
- CDC có 1 sự kiện `op='d'` cho `LX-DEL-001` (`before` giữ dữ liệu cũ, `after=None`) và 1 tombstone (`value=None`).
- Chuỗi trạng thái CDC của `LX-HOP-001`: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

Lưu ý khi code: tombstone có `value=None`, nên vòng lặp kiểm `value is None` trước khi đọc `value["op"]`, tránh `TypeError`.

### M2 — Transactional Outbox

`write_order_and_outbox_atomic` mở `with db.transaction():` rồi gọi `insert_shipment` và `insert_outbox_event` bên trong. Hai hàm này cũng dùng `db.transaction()`, nhưng engine phát hiện đang ở trong transaction (`_in_tx`) nên chỉ tham gia transaction ngoài, không commit riêng. Khi `fail_after_order=True`, hàm ném `RuntimeError` sau khi ghi đơn và trước khi ghi outbox → engine `ROLLBACK`.

Kết quả: ghi thành công thì cả `cod_shipments` và `outbox_events` đều có 1 dòng, `aggregateid=LX-OBX-01`; khi lỗi thì cả hai bảng đều rỗng (không còn đơn "mồ côi" thiếu sự kiện — đúng vấn đề dual write).

`route_outbox_event` gửi tới topic `logix.outbox.event.Shipment`, key = `aggregateid`, value = JSON đã parse từ `payload`, headers `event_id`/`event_type`. Ba sự kiện của `LX-KEY-99` cùng vào một partition và giữ thứ tự CREATED → IN_TRANSIT → COD_COLLECTED.

### M3 — Crash-and-Replay Proof

`consume_batch_with_sink` đọc bằng `poll_ordered_by_lsn`, bỏ qua tombstone, merge sink dùng `upsert_shipment`/`delete_shipment`, append sink dùng `append_shipment` và bỏ qua `op='d'`. Sau mỗi thông điệp tăng bộ đếm; nếu bằng `crash_after_n` thì ném `SimulatedCrashError` **trước** khi commit offset. Chỉ khi hết batch mới commit `offset + 1` cho từng partition.

Mỗi lượt dùng broker và sink mới, nạp 14 bản ghi của file sự kiện (12 c/u, 1 delete, 1 tombstone; trong đó LSN 109 xuất hiện hai lần ngay trong nguồn). Lượt có crash: lần consume đầu crash sau 4 thông điệp, lần consume thứ hai cùng group đọc lại từ offset chưa commit (tức từ đầu).

Kết quả bốn lượt (`crash_after_n=4`, trích [cp3-m3-metrics.json](../../lab/results/cp3-m3-metrics.json)):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
| --- | --- | --- | --- |
| Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| Merge có replay | 5 | 2.650.000 | `f5f29671…98fa56` (trùng golden) |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95…b17a9` |
| Append có replay | 16 | 10.900.000 | `dee53df5…4b65b` |

Phân biệt hai loại sai số:

- **Sai số do kiểu sink append** (có cả khi không crash): 12 dòng so với 5 dòng golden. Append ghi mỗi lần cập nhật thành một dòng mới, không xóa được `LX-2003`, và còn ghi trùng LSN 109 có sẵn trong nguồn → tổng COD 7.850.000 thay vì 2.650.000.
- **Sai số tăng thêm do replay**: 16 − 12 = **4 dòng** (`replay_extra_rows=4`), đúng bằng 4 thông điệp đã ghi vào sink trước khi crash (LSN 101–104) nhưng chưa commit offset nên bị đọc lại. Tổng COD tăng thêm 10.900.000 − 7.850.000 = 3.050.000 = 500.000 + 850.000 + 1.200.000 + 500.000.
- Merge sink không bị ảnh hưởng vì upsert theo `shipment_id` có chặn LSN (chỉ ghi khi LSN mới ≥ LSN hiện tại) và delete để lại watermark, nên ghi lại lần hai cho ra đúng trạng thái cũ → cùng SHA-256 với golden.

Test biên [pytest-edge.txt](../../lab/results/pytest-edge.txt) cũng xác nhận crash sau 2 và sau 8 thông điệp đều khớp golden, và một batch chỉ có tombstone vẫn commit offset mà không crash.

### M4 — Replication Slot Hygiene

Tạo slot `logix_cod_slot`, `pause_connector`, ghi 12 sự kiện nhiễu vào `audit_noise` (bảng ngoài publication, mỗi sự kiện \~4 KB).

Kết quả chạy thật:

- Lag khi connector dừng: **50.918 byte** &gt; ngưỡng 32.768 → `alert_triggered=True`. Retained WAL lúc đó cũng 50.918 byte.
- Phục hồi A: `resume_connector` + `emit_heartbeat` → `confirmed_flush_lsn` nhảy tới LSN của heartbeat → lag = **0**.
- Phục hồi B: `drop_replication_slot` + `reclaim_wal` → không còn slot nào giữ WAL → retained WAL = **0** byte.

Ý nghĩa: slot không active vẫn giữ WAL; bảng nhiễu không nằm trong publication nên connector không có sự kiện nào để xác nhận, heartbeat tạo một thay đổi trong publication để vị trí đã xác nhận tiến lên. Drop slot chỉ dùng khi không cần giữ lượt CDC đó nữa, vì sau khi drop sẽ mất vị trí đọc.

### M5 — Schema Evolution BACKWARD

So sánh candidate với schema mới nhất của subject: trường mới bắt buộc mà không có `default` → breaking; trường cũ đổi `type` → breaking; còn lại thì `register_raw`.

Kết quả chạy thật trên `schema_versions.json`:

- v1: compatible, version 1 (baseline).
- v2 (thêm `cod_fee_vnd`, `default: 0`): compatible, version 2.
- v3: bị từ chối, `breaking_fields=['customs_clearance_code']`, lý do: thêm trường bắt buộc không có default nên dữ liệu cũ không đọc được bằng schema mới.
- v4: bị từ chối, `breaking_fields=['cod_amount_vnd']`, lý do: đổi type `int` → `string`.
- Version chỉ tăng khi được chấp nhận: v3/v4 trả `registered_version=None`, registry vẫn dừng ở version 2.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần tham khảo Docker/dbt; không có log stretch.

## 4. Quyết định kỹ thuật

Cần ghi dữ liệu vào sink trước rồi mới commit offset. Nếu commit trước và hệ thống gặp sự cố khi chưa ghi xong, consumer sẽ bỏ qua những thông điệp chưa được ghi khi khởi động lại, dẫn đến mất dữ liệu (at-most-once). Ngược lại, ghi trước và commit sau (at-least-once) giúp tránh mất dữ liệu nhưng có thể gây trùng lặp. Trong bài thực nghiệm, do offset chưa được commit khi xảy ra crash nên 4 thông điệp có LSN từ 101–104 bị đọc và ghi lại lần thứ hai.

Merge có khả năng xử lý replay mà không làm sai lệch kết quả (idempotent) nhờ upsert theo `shipment_id`, kiểm tra LSN và lưu watermark của các bản ghi đã xóa. Sau replay, merge vẫn cho kết quả đúng với 5 dòng, tổng COD là 2.650.000đ và mã SHA-256 trùng với golden.
Trong khi đó, append luôn thêm dòng mới nên xảy ra hai loại sai lệch:

* Do cơ chế append: Ngay cả khi không crash, append tạo ra 12 dòng, dư 7 dòng so với golden vì không cập nhật, không xóa bản ghi cũ và nguồn có sẵn LSN 109 bị lặp.
* Do replay: Khi xảy ra crash, 4 dòng bị ghi thêm, nâng tổng số dòng từ 12 lên 16 và làm tổng COD tăng thêm 3.050.000đ.

Việc sử dụng baseline không có crash giúp tách biệt hai nguyên nhân sai lệch trên.

Trong mô phỏng, offset được lưu bằng dictionary trong bộ nhớ và commit theo partition ở cuối batch. Trong production, Kafka lưu offset trong topic `__consumer_offsets` để có thể khôi phục sau khi khởi động lại. Ngoài ra, nếu sử dụng auto-commit không phù hợp, offset có thể được commit trước khi sink ghi xong.

Nếu bắt buộc sử dụng append, cần loại bỏ bản ghi trùng theo cặp (shipment_id, lsn), sau đó lấy bản ghi có LSN lớn nhất của mỗi vận đơn và loại bỏ các vận đơn đã bị xóa. Vì vậy, append phải lưu cả sự kiện delete. Cách này giúp giữ được lịch sử thay đổi dữ liệu nhưng làm tăng độ phức tạp và chi phí truy vấn.

## 5. Khó khăn và cách xử lý

- File sự kiện có tombstone không có `lsn`. `poll_ordered_by_lsn` xếp nó cuối cùng; consumer phải kiểm `value is None` trước khi đọc `op`/`lsn`, nếu không sẽ lỗi `TypeError`. Test `test_tombstone_only_batch_does_not_crash_consumer` kiểm trường hợp này và vẫn yêu cầu commit offset của tombstone.
- LSN 109 bị lặp ngay trong nguồn. Ban đầu dễ nghĩ toàn bộ chênh lệch của append là do replay; bằng lượt baseline append không crash (12 dòng) mới tách được phần do kiểu sink và phần +4 dòng do replay.
- Gọi `insert_shipment` trong `with db.transaction()` có thể bị hiểu là commit sớm. Đọc `pipeline_engine.py` thấy transaction lồng nhau chỉ `yield` mà không commit, nên rollback ở transaction ngoài xóa được cả hai lần ghi; test rollback M2 xác nhận cả hai bảng rỗng.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí (RUBRIC) | Điểm tối đa | Tự đánh giá |
| --- | --- | --- |
| CP1 / M1 | 15 | Đạt: test M1 xanh, có log và giải thích |
| CP2 / M2 | 20 | Đạt: commit/rollback/routing xanh |
| CP3 / M3 | 35 | Đạt đủ hai tiêu chí: merge khớp golden (5 dòng, 2.650.000, cùng SHA-256); append 12 → 16 khi replay 4 thông điệp |
| CP4 / M4 | 15 | Đạt: lag 50.918 &gt; 32.768, heartbeat → 0, drop + reclaim → 0 |
| CP5 / M5 | 15 | Đạt: v1, v2 chấp nhận; v3, v4 từ chối với tên trường cụ thể |

FROZEN OK 17/17; toàn bộ `lab/tests` 33 passed. Không phát hiện mục chưa đạt.

Sử dụng AI: dùng Claude Code (Anthropic) để đọc đề, lập kế hoạch theo checkpoint, gợi ý và viết code cho 7 hàm TODO, chạy test và soạn bản nháp báo cáo này từ số liệu thực tế. Cách kiểm chứng: mọi số liệu trong báo cáo lấy từ lần chạy thật (log trong `lab/results`), chạy `check_frozen.py` để chắc chắn không sửa file khóa, và chạy lại autograder + edge tests sau từng checkpoint. Em đã đọc lại code và giải thích để có thể trả lời vấn đáp.

## 7. Tài liệu tham khảo

- Tài liệu đi kèm repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `lab/src/pipeline_engine.py`.
- Không dùng nguồn code bên ngoài.