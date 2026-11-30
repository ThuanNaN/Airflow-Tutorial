# Airflow Tutorial - VLAI

Kho đối chiếu (verification source) của khóa **Apache Airflow 3.4.0** (VLAI). Đây **không phải** dự án để học viên tự xây:
mỗi DAG trong `dags/` là bản chạy được của một chương, kèm test chạy trong container Docker và output thật đã chụp
trong [`docs/verified-outputs.md`](docs/verified-outputs.md). Mọi lệnh, output và con số trong bài học phải khớp file đó.

```text
Dockerfile (apache/airflow:3.4.0 + pytest, ...) -> image airflow-tutorial:3.4.0
  -> dags/ và broken_dags/  -> tests/ (pytest, chạy trong container)  -> docs/verified-outputs.md (output thật)
```

## Yêu cầu

- Docker (đang chạy). Không cần cài Python hay Airflow trên máy.
- Lần chạy đầu `tests/run_in_container.sh` tự build image dẫn xuất `airflow-tutorial:3.4.0` từ `Dockerfile`
  (`FROM apache/airflow:3.4.0` + pytest, scikit-learn, pandas, joblib, numpy đã ghim phiên bản). Bước build tải các gói PyPI đó
  và cần image gốc `apache/airflow:3.4.0` (phải có sẵn hoặc được tải về).
- Kích thước image đo bằng `docker images` ngày 2026-11-30 (xem mục "Image sizes and smoke run" trong `docs/verified-outputs.md`): `apache/airflow:3.4.0` disk usage 3.2GB / content size 648MB; `airflow-tutorial:3.4.0` disk usage 3.22GB / content size 651MB.

## Chạy một DAG

```bash
# Lưu ý: repo GitHub này chưa được publish; ghi chú này sẽ bị xóa khi repo có mặt.
git clone https://github.com/ThuanNaN/Airflow-Tutorial.git
cd Airflow-Tutorial

tests/run_in_container.sh airflow version                          # 3.4.0
tests/run_in_container.sh airflow dags test hello 2025-01-01       # chạy DAG hello với logical_date 2025-01-01
tests/run_in_container.sh airflow tasks list ch02_first_dag
```

Mỗi lệnh chạy trong một container mới với SQLite mới (`/tmp/airflow.db` trong container, mất khi container thoát),
repo được mount vào `/opt/airflow/repo`. `dag_id` luôn trùng tên file (không có `.py`).

Lưu ý: `airflow dags test` **tạo DagRun thật** (`run_id=manual__...`) và task instance trong metadata DB, không phải lệnh
không có tác dụng phụ. Vì DB nằm trong container dùng một lần nên không ảnh hưởng gì sau khi lệnh kết thúc.
Không truyền ngày thì `dags test` dùng "bây giờ" làm logical_date; truyền ngày ISO để chạy lặp lại được.

## Chạy test

```bash
tests/run_in_container.sh pytest -q tests                      # toàn bộ suite
tests/run_in_container.sh pytest -v tests/test_ch04_branching.py
bash tests/smoke.sh                                           # kiểm tra Docker rồi chạy toàn bộ suite
```

Một số test (ch05 asset, ch08 pools, ch10 callback, broken asset) dựng `airflow api-server` + `airflow scheduler` thật trong
container nên chậm hơn `dags test`. `tests/test_dags_import.py` là import guard: mọi DAG trong `dags/` phải import không lỗi
và không có `DeprecationWarning` của Airflow (`bag.captured_warnings == {}`).

## Chương, DAG, test, output đã kiểm chứng

| Chương | DAG | Test | Mục trong `docs/verified-outputs.md` |
|---|---|---|---|
| ch02 | `dags/ch02_first_dag.py` (và `dags/hello.py`) | `tests/test_ch02_first_dag.py` | ch02 - first DAG |
| ch03 | `dags/ch03_taskflow_xcom.py` | `tests/test_ch03_taskflow_xcom.py` | ch03 - TaskFlow and XCom |
| ch04 | `dags/ch04_branching.py` | `tests/test_ch04_branching.py` | ch04 - branching, trigger rules, short circuit |
| ch05 | `dags/ch05_scheduling.py`, `dags/ch05_asset_producer.py`, `dags/ch05_asset_consumer.py` | `tests/test_ch05_scheduling.py` | ch05 - scheduling, backfill, assets |
| ch06 | `dags/ch06_connections_variables.py` | `tests/test_ch06_connections_variables.py` | ch06 - connections and variables |
| ch08 | `dags/ch08_pools.py` | `tests/test_ch08_pools.py` | ch08 - pools and concurrency |
| ch09 | `dags/ch09_testing.py` | `tests/test_ch09_testing.py` | ch09 - testing and debugging DAGs |
| ch10 | `dags/ch10_callbacks.py` | `tests/test_ch10_callbacks.py` | ch10 - callbacks and notifiers |
| ch11 | `dags/ch11_ml_gate.py` | `tests/test_ch11_ml_gate.py` | ch11 - ML quality gate |
| capstone | `dags/du_an_tong_hop.py` (+ `dags/sentiment_helpers/`) | `tests/test_capstone.py` | capstone - sentiment pipeline `du_an_tong_hop` |
| "AI gets it wrong" | `broken_dags/*.py` | `tests/test_broken.py` | broken-dags |

Số chương = số thứ tự topic của khóa, không tính bài giới thiệu. Không có DAG cho ch07 trong repo này. `tests/helpers.py` chứa helper dùng chung
(chạy DAG, đọc XCom, dựng scheduler thật).

## Output đã kiểm chứng (trích nguyên văn)

Chi tiết và đầy đủ nằm trong [`docs/verified-outputs.md`](docs/verified-outputs.md). Vài ví dụ ngắn:

```console
$ airflow version
3.4.0
```

```console
$ airflow tasks list ch02_first_dag
done
print_date
say_hello
```

```console
$ airflow dags backfill ch05_scheduling
airflow dags command error: argument COMMAND: Command `dags backfill` has been removed. Please use `airflow backfill create`, see help above.
```

Gate ML ch11 (`LogisticRegression`, `make_classification(n_samples=1000, ..., random_state=42)`, 80/20):
accuracy trên 200 dòng test là `0.815`; ngưỡng mặc định `0.80` đi nhánh `deploy`, `CH11_THRESHOLD=1.01` đi nhánh `alert`.
Capstone `du_an_tong_hop`: accuracy `0.925` trên mọi lần chạy.

Toàn bộ suite, đo trong lúc phát triển (ghi trong `docs/verified-outputs.md`):
`tests/run_in_container.sh pytest -q tests` -> `49 passed in 251.26s (0:04:11)`.
Chạy `bash tests/smoke.sh` ngày 2026-11-29: dòng cuối `49 passed in 251.25s (0:04:11)`, exit code 0 (ghi trong mục "Image sizes and smoke run" của `docs/verified-outputs.md`).

## Những gì KHÔNG được kiểm chứng ở đây

- CeleryExecutor nhiều worker; KubernetesExecutor và KubernetesPodOperator.
- Gửi email thật (SMTP) và Slack: `SmtpNotifier`/`SlackNotifier` chỉ được import, chưa chạy.
- `on_failure_callback` cấp DAG khi KHÔNG có `airflow dag-processor`: chưa thử (test ch10 dưới scheduler thật luôn chạy kèm dag-processor), nên không có khẳng định nào.
- StatsD / Prometheus metrics.
- Secret backend.
- MLflow và Feast.
- Masking giá trị nhạy cảm dưới scheduler/worker thật: dưới `airflow dags test` và CLI, biến có tên chứa `password` và mật khẩu
  connection được in rõ; chưa kiểm tra dưới scheduler thật nên không đưa ra khẳng định nào.
- File docker-compose chính thức của 3.4.0 chỉ được **đọc** (xem `docs/compose-3.4.0-services.md`), chưa chạy `docker compose`.
- Chỉ chạy trong một container, SQLite; không thử Postgres hay triển khai production. Pool chỉ thấy tác dụng dưới scheduler
  thật (`dags test` chạy task lần lượt); ch11 và capstone chỉ chạy bằng `dag.test()` trong một process, thư mục làm việc dùng
  chung chưa thử với nhiều worker.

## `broken_dags/`

Các file trong `broken_dags/` **cố ý lỗi** (phục vụ bài "AI viết sai"), nên được để ngoài `dags/` để không làm hỏng import guard
và `airflow dags list` của các DAG thật. Test nạp chúng bằng cách trỏ `AIRFLOW__CORE__DAGS_FOLDER` hoặc `DagBag(dag_folder=...)`
vào đó. Đừng chuyển chúng vào `dags/`.

## Cấu trúc

```
dags/                      DAG của từng chương (dag_id = tên file)
dags/sentiment_helpers/    hàm phụ của capstone
broken_dags/               DAG cố ý lỗi, nằm ngoài dags/
tests/                     pytest, helpers.py, run_in_container.sh, smoke.sh
Dockerfile                 image dẫn xuất airflow-tutorial:3.4.0
docs/verified-outputs.md   output thật đã chụp, nguồn sự thật cho nội dung bài học
docs/compose-3.4.0-services.md  danh sách service của compose 3.4.0 (chỉ đọc, chưa chạy)
```
