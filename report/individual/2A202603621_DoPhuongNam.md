# BÁO CÁO CÁ NHÂN — LAB 19: LAKEHOUSE VÀ QUẢN LÝ DỮ LIỆU AI CÓ PHIÊN BẢN

**K5 · L3/L4 · Track 2 · Day 19**  
**Ngày thực hiện:** 03/12/2026

## 1. Thông tin

- **Họ và tên:** Đỗ Phương Nam
- **MSSV:** 2A202603621
- **Lớp/nhóm:** K5 – L3/L4 – Track 2
- **Repo bài nộp:** https://github.com/donam02zx/K5-L3L4-Track2-DAY19-DoPhuongNam-2A202603621-Lakehouse-AI-Data
- **Commit nền hiện tại:** `928a42e5b4e957af73319e24a3b80dc112491c88`. **SHA commit cuối dùng để nộp:** cập nhật sau khi commit bản báo cáo và các thay đổi cuối cùng.
- **Hệ điều hành:** Windows 11
- **Môi trường Python:** Python 3.12.10, chạy trong virtual environment `.venv`
- **Dependencies:** NumPy 2.0.2, pytest 8.4.2

## 2. Tóm tắt cách làm

Lab 19 sử dụng bộ dữ liệu tổng hợp LogiX-VN để thực hành các khái niệm quản lý dữ liệu có phiên bản trong Lakehouse: truy vấn lại snapshot cũ, quản lý thao tác đọc/ghi thông qua Catalog, phân biệt xóa logic và xóa vật lý, cập nhật embedding theo nội dung thay đổi, partition pruning và nâng cấp format version từ Iceberg v2 lên v3.

Phần triển khai của bài nằm trong `lab/src/template.py`. Các bước chính được thực hiện như sau:

1. Tính `chunk_hash` cho nội dung mỗi chunk bằng SHA-256, sau đó tạo `run_manifest.json` để ghim snapshot, model, dimension, prompt version và index version của một lần chạy.
2. Tạo hai phiên bản dữ liệu v1 và v2, đọc lại snapshot v1 thông qua `snapshot_id` trong manifest và so sánh với dữ liệu latest.
3. So sánh cách đọc trực tiếp qua metadata path với thao tác ghi qua `LocalIcebergCatalog`; kiểm tra việc Catalog tạo snapshot mới sau khi ghi.
4. Thực hiện logical delete, expire snapshot và orphan cleanup theo từng giai đoạn để quan sát riêng trạng thái dữ liệu trong snapshot và file vật lý trên đĩa.
5. Sử dụng khóa `(chunk_hash, model_id, dimension)` để chỉ embedding lại những nội dung hoặc cấu hình embedding chưa có.
6. Tạo các data file theo depot/region, sau đó kiểm tra khả năng loại bỏ file không phù hợp ngay từ partition metadata.
7. Thực hiện Stretch S1 để mô phỏng nâng cấp format version 2 lên version 3, bật `_row_id` và tạo sidecar deletion vector.

**Giới hạn của môi trường lab:** Đây là engine giáo dục mô phỏng một số hành vi của Iceberg bằng JSON/JSONL. Các file trong `puffin/` là sidecar JSON mô phỏng deletion vector, không phải Puffin binary chuẩn. `DeterministicMrlEmbedder` là test double sinh vector xác định từ hash, không tải hoặc chạy model Qwen thật và không đánh giá chất lượng semantic search. Vì vậy, kết quả chứng minh logic trong phạm vi bài thực hành, không phải triển khai Iceberg/Spark/DuckDB production.

## 3. Kết quả và bằng chứng

Code triển khai: `lab/src/template.py`  
Các log kiểm thử và manifest: `lab/results/pytest-core.txt`, `lab/results/pytest-edge.txt`, `lab/results/pytest-stretch.txt`, `lab/results/run_manifest.json`.

### M1 — Time Travel và Run Manifest

**Cách thực hiện:**

- Nạp corpus v1 và tính `chunk_hash` cho từng chunk.
- Tạo snapshot đầu tiên, sau đó gọi `build_run_manifest(...)` và lưu manifest ra `run_manifest.json`.
- Cập nhật corpus sang v2, trong đó chính sách COD thay đổi từ `1.5%` thành `2.0%`, tạo snapshot mới.
- Đọc lại manifest từ đĩa và dùng `snapshot_id` của manifest để truy vấn dữ liệu lịch sử; đồng thời đọc latest để so sánh.

**Kết quả:**

- Snapshot v1: `1001`.
- Snapshot v2: `1002`.
- Đọc snapshot v1 cho thấy `CHUNK-COD-01A` vẫn chứa mức phí COD `1.5%`.
- Đọc latest cho thấy `CHUNK-COD-01A` chứa mức phí mới `2.0%`.
- Sau khi đọc snapshot cũ, `current_snapshot_id` vẫn là `1002`, không bị chuyển ngược về `1001`.
- Snapshot cũ có 8 `chunk_hash`.
- `lab/results/run_manifest.json` ghi `run_id = run-001`, `table_name = logix.policy_chunks`, `snapshot_id = 1001`, `model_id = Qwen3-Embedding-0.6B-LocalZeroKey`, `dimension = 64`, `prompt_version = ops-assistant-v2.3` và `index_version = cosine-mrl64-v1`.

**Giải thích:** `snapshot_id` trong manifest đóng vai trò ghim phiên bản dữ liệu được sử dụng cho lần chạy trước đó. Time Travel chỉ đọc dữ liệu từ snapshot được chỉ định; nó không thay đổi metadata để cập nhật `current-snapshot-id`. Vì vậy có thể tái hiện dữ liệu lịch sử mà vẫn giữ bảng hiện tại ở snapshot v2.

**Bằng chứng:** `build_run_manifest`, `run_time_travel_proof` trong `lab/src/template.py`; `lab/results/run_manifest.json`; `lab/results/pytest-core.txt`.

### M2 — Direct Path và Catalog

**Cách thực hiện:**

- Tạo bảng và nạp 8 chunk từ corpus v1.
- Dùng `DirectPathTableReader` đọc trực tiếp qua metadata path.
- Thử ghi dữ liệu qua direct path và bắt lỗi `PermissionError`.
- Mở bảng thông qua Catalog và append thêm một chunk, sau đó đọc lại dữ liệu.

**Kết quả:**

- Direct path đọc được 8 dòng.
- Thao tác ghi qua direct path bị từ chối.
- Ghi qua Catalog thành công, số dòng tăng từ 8 lên 9.
- Snapshot của bảng được cập nhật sau thao tác ghi qua Catalog.

**Giải thích:** Phần xử lý của bảng tạo data file, manifest và snapshot mới, đồng thời chuẩn bị metadata version mới. Phần trách nhiệm đặc thù của Catalog là công bố metadata bằng cơ chế compare-and-swap (CAS): Catalog kiểm tra version hiện tại trong catalog có còn khớp với `expected_version` mà writer đọc trước đó hay không; chỉ khi khớp mới cho phép cập nhật version và metadata pointer. Thao tác CAS chạy dưới writer lock. Khi ghi catalog, engine ghi document tạm rồi dùng `os.replace` để thay thế file catalog, giúp reader nhìn thấy toàn bộ document cũ hoặc document mới thay vì trạng thái ghi dở. Nếu version đã thay đổi do writer khác commit trước, CAS báo xung đột và không công bố metadata mới. Vì vậy, Catalog không đơn thuần là nơi tự tạo nội dung data file; vai trò quan trọng của nó là kiểm soát cạnh tranh và cập nhật con trỏ metadata một cách nguyên tử.

**Bằng chứng:** `run_direct_vs_catalog_drill` trong `lab/src/template.py`; `lab/results/pytest-core.txt`.

### M3 — Delete-But-Still-There

**Cách thực hiện:**

- Nạp corpus v1 vào một data file.
- Append riêng chunk `CHUNK-RECALL-01` trong một commit khác để có thể theo dõi file vật lý chứa chunk này.
- Gọi `logical_delete(...)`, sau đó kiểm tra latest snapshot, snapshot trước khi xóa và sự tồn tại của file.
- Gọi `expire_snapshots(keep_last=1)`, kiểm tra lại khả năng đọc snapshot cũ và sự tồn tại của file.
- Cuối cùng gọi `remove_orphan_files()` để thu hồi file không còn được bất kỳ snapshot **còn sống** nào tham chiếu.

**Kết quả:**

- Sau logical delete, `CHUNK-RECALL-01` không còn xuất hiện trong latest snapshot.
- Chunk vẫn đọc được từ snapshot trước thời điểm xóa.
- File vật lý vẫn còn trên đĩa sau logical delete.
- Sau `expire_snapshots(keep_last=1)`, snapshot cũ không còn đọc được qua Catalog, nhưng file vật lý vẫn tồn tại.
- Sau `remove_orphan_files()`, đúng 1 file dữ liệu orphan dạng `data/part-*.jsonl` được xóa khỏi đĩa.

**Giải thích:** Logical delete tạo trạng thái snapshot mới không còn hiển thị chunk, nhưng không xóa ngay data file vì một hoặc nhiều snapshot còn sống vẫn có thể tham chiếu tới file đó. `expire_snapshots` loại các snapshot hết hạn khỏi metadata và làm chúng không còn truy vấn được qua Catalog, nhưng bản thân thao tác này không unlink file. `remove_orphan_files()` mới thực hiện việc đối chiếu file với **toàn bộ snapshot còn sống**: hàm duyệt mọi snapshot còn được giữ, lần theo manifest list và manifest để lập hợp các file đang được tham chiếu, rồi mới xóa file trong `data/` hoặc `puffin/` không thuộc hợp đó. Vì vậy, một file chỉ là orphan khi không còn snapshot còn sống nào tham chiếu đến nó, chứ không phải chỉ vì snapshot hiện tại không tham chiếu.

**Bằng chứng:** `run_delete_but_still_there_drill` trong `lab/src/template.py`; `lab/results/pytest-core.txt`; `lab/results/pytest-edge.txt`.

### M4 — Hash-Keyed Incremental Re-Embed

**Cách thực hiện:**

Hàm `reembed_incremental(...)` sử dụng khóa kết hợp gồm `(chunk_hash, model_id, dimension)`. Trước khi gọi embedder, chương trình kiểm tra khóa này đã tồn tại trong danh sách embedding hay chưa. Nếu đã tồn tại thì giữ lại vector cũ; nếu chưa tồn tại thì tạo vector mới và bổ sung thành một hàng embedding riêng.

**Kết quả:**

| Giai đoạn | Dimension | Số lần gọi embedder |
|---|---:|---:|
| Tạo embedding ban đầu cho 8 chunk v1 | 64 | 8 |
| Cập nhật từ v1 sang v2, chỉ 2 chunk đổi nội dung | 64 | 2 |
| Chuyển sang dimension mới cho toàn bộ 8 chunk | 128 | 8 |
| **Tổng số hàng embedding được giữ lại** | **64 và 128** | **18 hàng** |

Kết quả cuối có cả vector 64 chiều và 128 chiều. Các vector cũ không bị ghi đè hoặc xóa khi tạo vector mới cho dimension 128.

**Giải thích:** `chunk_hash` nhận diện nội dung; `model_id` nhận diện model tạo vector; `dimension` nhận diện kích thước vector. Cùng một nội dung nhưng khác model hoặc dimension có thể tạo ra embedding khác nhau, vì vậy chỉ dùng `chunk_hash` sẽ không đủ để nhận diện một embedding cụ thể. Khóa kết hợp giúp tránh cache hit sai và hỗ trợ hai phiên bản embedding cùng tồn tại trong giai đoạn chuyển đổi.

**Bằng chứng:** `reembed_incremental`, `run_hash_keyed_reembed_drill` trong `lab/src/template.py`; `lab/results/pytest-core.txt`; `lab/results/pytest-edge.txt`.

### M5 — Partition Pruning

**Cách thực hiện:**

Bảng được tạo với partition spec mô phỏng `bucket(4, depot_id)` và `truncate(2, region)`. Tám chunk được chia thành bốn nhóm theo depot và ghi thành bốn data file riêng. Sau đó chương trình chạy `explain_pruning(region_prefix="HN", depot_id="HN-CG")`.

**Kết quả:**

- Tổng số data file: 4.
- Số file được quét: 1.
- Số file bị bỏ qua (pruned): 3.
- Kết quả trả về đúng hai chunk: `CHUNK-COD-01A` và `CHUNK-COD-01B`.

**Giải thích chi tiết:**

- `bucket(4, depot_id)` ánh xạ depot vào một trong bốn bucket. Khi truy vấn `depot_id="HN-CG"`, engine tính bucket của giá trị này và chỉ giữ các file có partition summary chứa bucket tương ứng.
- `truncate(2, region)` lấy hai ký tự đầu của region. Điều kiện `region_prefix="HN"` vì vậy chỉ phù hợp với các file có region prefix là `HN`.
- Trong dữ liệu của bài, các nhóm có partition tương ứng: `HN-CG` thuộc bucket 1 và prefix `HN`; `HN-DD` thuộc bucket 0 và prefix `HN`; `SG-Q1` thuộc bucket 0 và prefix `SG`; `DN-HC` thuộc bucket 3 và prefix `DN`.
- File `HN-CG` thỏa cả điều kiện bucket và region nên được quét. `HN-DD` có cùng prefix `HN` nhưng khác bucket nên bị loại nhờ bucket transform. `SG-Q1` và `DN-HC` không thỏa điều kiện region, đồng thời bucket cũng không khớp, nên bị loại trước khi đọc nội dung file.

Vì vậy chỉ một trong bốn file cần quét, còn ba file được pruning ở tầng partition/manifest. Lưu ý engine lab sử dụng MD5 để mô phỏng phép bucket một cách xác định; đây là cách triển khai của engine giáo dục trong bài, không nên đồng nhất với chi tiết hash transform của Iceberg production.

**Bằng chứng:** `run_partition_pruning_drill` trong `lab/src/template.py`; `lab/results/pytest-core.txt`; `lab/results/pytest-edge.txt`.

### Stretch S1 — Nâng cấp Iceberg v2 lên v3 (tùy chọn)

**Cách thực hiện:**

- Tạo bảng ở format version 2 và nạp 8 chunk từ corpus v1 để tạo snapshot v2.
- Gọi `upgrade_to_v3()` để nâng format version lên 3 và bật row lineage thông qua `_row_id`.
- Thực hiện logical delete đối với `CHUNK-SLA-04B`, tạo snapshot v3.
- Đọc lại cả snapshot v2 và snapshot v3, đồng thời kiểm tra file sidecar deletion vector trong thư mục `puffin/`.

**Kết quả:**

- Format version sau nâng cấp: `3`.
- Snapshot v2 có 8 dòng.
- Snapshot v3 có 7 dòng sau khi xóa `CHUNK-SLA-04B`.
- Các dòng đọc được ở hai snapshot đều có `_row_id`.
- Có file sidecar dạng `puffin/dv-*.json`.
- Log Stretch ghi nhận `2 passed, 8 deselected`.

**Giải thích:** Snapshot v2 giữ nguyên trạng thái trước khi xóa nên vẫn có 8 dòng. Sau khi nâng cấp format và logical delete ở v3, snapshot mới có 7 dòng. Deletion vector sidecar lưu thông tin row ID bị xóa thay vì sửa trực tiếp data file. Trong lab, sidecar được biểu diễn bằng JSON để minh họa cơ chế; đây không phải file Puffin binary chuẩn có thể đem trực tiếp vào một hệ Iceberg production.

**Bằng chứng:** `run_v2_to_v3_upgrade_drill` trong `lab/src/template.py`; `lab/results/pytest-stretch.txt`.

### Tổng hợp kết quả kiểm thử

Các file log hiện có trong `lab/results/` ghi nhận:

| File bằng chứng | Kết quả |
|---|---:|
| `pytest-core.txt` | 8 passed, 2 deselected |
| `pytest-edge.txt` | 20 passed |
| `pytest-stretch.txt` | 2 passed, 8 deselected |
| `run_manifest.json` | Snapshot được ghim: 1001; dimension: 64 |
| `check_frozen.py` | FROZEN OK, 17/17 file được bảo vệ khớp |

Các test được chạy bằng `lab/tools/test_lab.py` theo cấu hình của repo. Các trường hợp `deselected` là test không thuộc marker được chọn trong lệnh chạy tương ứng, không phải test thất bại.

## 4. Quyết định kỹ thuật và phần giải thích sâu

### 4.1. Vì sao đọc snapshot cũ không làm bảng quay về bản cũ?

Khi gọi `read_rows(snapshot_id=1001)`, engine lấy manifest list gắn với snapshot `1001` để đọc dữ liệu lịch sử. Đây là thao tác đọc, không sửa metadata và không cập nhật `current-snapshot-id`. Vì vậy sau khi đọc lịch sử, snapshot hiện tại vẫn là `1002`.

Đọc lịch sử khác với rollback. Rollback là một thao tác riêng, cần commit metadata mới để thay đổi con trỏ current snapshot. Trong engine, thao tác này được thể hiện bằng `rollback_to_snapshot(...)`. Do đó Time Travel phục vụ tái hiện dữ liệu cũ, còn rollback mới thay đổi trạng thái hiện hành của bảng.

### 4.2. Sau khi expire snapshot, vì sao file vẫn còn trên đĩa? Cái gì mới thực sự xóa file?

`expire_snapshots(keep_last=1)` loại bỏ các snapshot cũ khỏi danh sách snapshot còn hiệu lực trong metadata. Thao tác này làm snapshot đã expire không còn được truy vấn qua Catalog, nhưng không trực tiếp xóa các data file vật lý.

File chỉ được thu hồi ở bước `remove_orphan_files()`. Hàm này duyệt **tất cả snapshot còn sống**, lần theo manifest list và manifest để lập hợp các file còn được tham chiếu. Sau đó nó kiểm tra các file trong `data/` và `puffin/`; chỉ file không được bất kỳ snapshot còn sống nào tham chiếu mới bị xóa. Vì vậy expire snapshot và orphan cleanup là hai bước khác nhau: một bước dọn metadata/lịch sử, bước còn lại thu hồi file không còn được snapshot còn sống nào sử dụng.

### 4.3. Vì sao khóa embedding phải gồm `model_id` và `dimension`, không chỉ `chunk_hash`?

`chunk_hash` chỉ cho biết nội dung chunk có giống nhau hay không. Nó không xác định vector được tạo ra bởi model nào và có bao nhiêu chiều.

Với cùng một nội dung:

- Hai model khác nhau có thể tạo ra hai không gian embedding khác nhau.
- Cùng một model nhưng dimension 64 và 128 tạo ra vector có kích thước và biểu diễn khác nhau.

Nếu chỉ cache theo `chunk_hash`, hệ thống có thể lấy nhầm vector 64 chiều khi cần 128 chiều hoặc lấy vector từ model khác. Khóa `(chunk_hash, model_id, dimension)` xác định đúng phiên bản embedding cần dùng. Đổi lại, các vector của model/dimension cũ vẫn được giữ lại nên cần có chính sách quản lý vòng đời dữ liệu nếu triển khai thực tế.

### 4.4. Vì sao lọc HN-CG bỏ qua được 3 file? Bucket hash và region prefix đóng vai trò gì?

Điều kiện truy vấn sử dụng đồng thời depot `HN-CG` và region prefix `HN`. Bucket transform chuyển `depot_id` thành bucket số; truncate transform lấy hai ký tự đầu của region. Engine so sánh hai thông tin này với partition summary của từng data file trước khi quyết định có quét file hay không.

Trong dữ liệu lab, `HN-CG` có bucket 1 và region prefix `HN`; `HN-DD` có bucket 0 và prefix `HN`; `SG-Q1` có bucket 0 và prefix `SG`; `DN-HC` có bucket 3 và prefix `DN`. Chỉ file `HN-CG` thỏa đồng thời cả hai điều kiện. `HN-DD` bị loại nhờ bucket dù cùng region prefix; hai file `SG-Q1` và `DN-HC` bị loại do region prefix không khớp và bucket cũng không trùng.

Bucket hash giúp phân biệt các giá trị depot trong số lượng bucket giới hạn; region prefix giúp loại các vùng khác ngay ở tầng phân vùng. Kết hợp hai điều kiện làm giảm số file cần đọc từ 4 xuống 1.

### 4.5. Ghi trực tiếp vào file mà không qua Catalog nguy hiểm ở đâu?

Ghi trực tiếp vào file có thể bỏ qua control plane quản lý metadata và snapshot. Nếu chỉ tạo hoặc sửa data file mà không có Catalog công bố một metadata version/snapshot hợp lệ, file có thể không được snapshot nào tham chiếu, hoặc metadata vẫn trỏ tới trạng thái cũ. Nếu nhiều writer cùng cập nhật, thao tác ghi ngoài Catalog cũng bỏ qua cơ chế khóa và kiểm soát xung đột khi commit.

Trong engine của lab, `DirectPathTableReader` được thiết kế read-only và từ chối ghi bằng `PermissionError`. Muốn ghi dữ liệu cần thông qua `LocalIcebergCatalog`, để thao tác append tạo data file, manifest, snapshot và cập nhật con trỏ metadata theo luồng commit của Catalog. Đây là cách tránh trạng thái bảng không nhất quán do ghi file rời rạc.

**Điểm cần phân biệt khi giải thích với TA:** thao tác tạo data file, manifest và snapshot thuộc luồng xử lý của bảng. Catalog đảm nhiệm bước CAS để công bố metadata: kiểm tra version hiện tại có bằng version writer kỳ vọng hay không; thực hiện dưới writer lock; nếu hợp lệ thì cập nhật metadata pointer, ghi document catalog mới qua file tạm và thay thế bằng `os.replace`. Nhờ đó, hai writer cùng dựa trên một version không thể âm thầm ghi đè commit của nhau: writer đến sau sẽ gặp optimistic concurrency conflict nếu version đã tăng.

### 4.6. Quyết định kỹ thuật và đánh đổi

Tôi sử dụng khóa kết hợp `(chunk_hash, model_id, dimension)` cho incremental re-embedding. Cách này tránh embedding lại chunk không đổi khi cập nhật corpus, đồng thời tránh sử dụng nhầm vector khi model hoặc dimension thay đổi.

Đánh đổi là số hàng embedding được giữ lại tăng lên trong thời gian chuyển đổi: bài lab có 8 vector ban đầu ở 64 chiều, thêm 2 vector cho nội dung thay đổi ở 64 chiều và thêm 8 vector ở 128 chiều, tổng cộng 18 hàng. Khi triển khai thực tế, cần cân nhắc dung lượng lưu trữ, chính sách giữ/xóa vector cũ và cách chuyển index sang phiên bản mới.

## 5. Khó khăn và cách xử lý

Khó khăn chính trong quá trình thiết lập môi trường là tương thích giữa phiên bản Python và NumPy.

Ban đầu, khi sử dụng Python 3.14 cùng NumPy 2.0.2, pip không tìm được bản cài sẵn phù hợp nên chuyển sang build NumPy từ source bằng MinGW. Quá trình build và cài đặt đã hoàn tất, nhưng lỗi xảy ra ở giai đoạn import hoặc chạy NumPy: bản NumPy được build theo cấu hình MinGW bị segmentation fault. Trong output còn xuất hiện cảnh báo của NumPy rằng “CRASHES ARE TO BE EXPECTED”, cho thấy môi trường runtime này không ổn định dù quá trình cài đặt đã thành công.

Để khắc phục, tôi chuyển sang Python 3.12.10, tạo lại virtual environment `.venv` và cài dependency theo `lab/config/requirements.txt`. Môi trường sử dụng NumPy 2.0.2 và pytest 8.4.2; các bài kiểm tra core, edge và stretch chạy được theo log đã lưu trong `lab/results/`.

Một điểm cần chú ý khi thực hiện là phải phân biệt ba trạng thái trong M3: dữ liệu đã bị ẩn khỏi latest snapshot, snapshot lịch sử đã expire và file vật lý đã được thu hồi. Nếu chỉ kiểm tra kết quả truy vấn mà không kiểm tra `Path.exists()` trên file, sẽ dễ nhầm logical delete với xóa file thực tế.

## 6. Tự đánh giá và sử dụng AI

### 6.1. Tự đánh giá theo rubric

| Tiêu chí | Trọng số | Kết quả tự kiểm tra |
|---|---:|---|
| CP1 / M1 — Time Travel và Run Manifest | 25 điểm | Đạt theo log: đọc được dữ liệu COD 1.5% ở snapshot cũ, 2.0% ở latest; current snapshot vẫn là 1002. |
| CP2 / M2 — Direct Path và Catalog | 10 điểm | Đạt theo log: direct path đọc 8 dòng và từ chối ghi; Catalog ghi thành 9 dòng và tạo snapshot mới. |
| CP3 / M3 — Delete-But-Still-There | 25 điểm | Đạt theo log: logical delete, expire snapshot và orphan cleanup cho kết quả đúng; một data file orphan được xóa ở bước cleanup. |
| CP4 / M4 — Hash-Keyed Incremental Re-Embed | 25 điểm | Đạt theo log: số lần gọi embed là 8, 2, 8; tổng 18 hàng và có cả 64d/128d. |
| CP5 / M5 — Partition Pruning | 15 điểm | Đạt theo log: 4 file, quét 1, bỏ qua 3 và trả về đúng hai chunk COD. |
| Stretch S1 | +5 điểm | Hai test Stretch pass; nâng format version lên 3, snapshot v2 có 8 dòng, snapshot v3 còn 7 dòng sau khi xóa `CHUNK-SLA-04B`; có sidecar deletion vector và `_row_id`. |

Theo log hiện có, các kiểm tra của 5 milestone Core và 2 test Stretch đều đạt. Đây là kết quả tự kiểm bằng test, không phải điểm chính thức; điểm cuối cùng do TA đánh giá dựa trên code, commit, bằng chứng và khả năng giải thích.

### 6.2. Sử dụng AI và cách tự kiểm chứng

- **Claude Code:** hỗ trợ viết phần triển khai trong `lab/src/template.py` và hỗ trợ xem lại nội dung báo cáo.
- **Phần tự kiểm chứng:** tôi sử dụng autograder để kiểm tra các milestone, chạy edge tests để kiểm tra tình huống biên, chạy `check_frozen.py` để xác nhận các file được bảo vệ không bị thay đổi và lưu kết quả vào `lab/results/`.

## 7. Tài liệu tham khảo

1. `README.md` — mục tiêu, cấu trúc và giới hạn mô phỏng của Lab 19.
2. `docs/student_guide.md` — hướng dẫn thực hiện M1–M5 và Stretch S1.
3. `docs/RUBRIC.md` — tiêu chí đánh giá CP1–CP5 và điểm Stretch.
4. `docs/RULES.md` — quy định làm bài, AI, FROZEN và bằng chứng.
5. `docs/SUBMISSION.md` — yêu cầu cấu trúc và cách nộp bài.
6. `lab/src/lakehouse_engine.py` — engine mô phỏng Catalog, snapshot, delete, partition pruning và deletion vector.
7. `lab/src/template.py` — phần triển khai các milestone của bài lab.
8. Apache Iceberg Documentation: https://iceberg.apache.org/.

---

