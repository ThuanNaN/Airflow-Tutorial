# AGENTS.md

Repo đối chiếu của khóa Apache Airflow 3.4.0 (VLAI). Không phải dự án cho học viên xây: đây là nguồn kiểm chứng, số liệu,
lệnh và output trong bài học phải khớp `docs/verified-outputs.md`.

## Chạy

```bash
tests/run_in_container.sh airflow dags test <dag_id> <ISO date>   # chạy một DAG
tests/run_in_container.sh pytest -q tests                        # toàn bộ suite
bash tests/smoke.sh                                              # kiểm tra Docker rồi chạy toàn bộ suite
```

## Quy ước

- Chỉ dùng API Airflow 3.x: `from airflow.sdk import dag, task, Asset, Variable, BaseHook, BaseNotifier`, v.v. Không dùng
  `airflow.decorators`, `airflow.notifications.*` và các import đã deprecated. `tests/test_dags_import.py` (import guard) phải xanh:
  DAG trong `dags/` import không lỗi và `bag.captured_warnings == {}`.
- Chạy test/DAG chỉ qua `tests/run_in_container.sh` (image `airflow-tutorial:3.4.0`). Không cài Airflow vào máy, không pull image khác.
- `dag_id` = tên file (không có `.py`). Số chương `chNN` = số thứ tự topic của khóa; không đánh số lại.
- File cố ý lỗi chỉ nằm trong `broken_dags/`, không bao giờ trong `dags/`.
- Output đưa vào `docs/verified-outputs.md` phải chụp từ lần chạy thật, chép nguyên văn (chỉ lọc dòng log bằng `grep` và nói rõ).
  Không bịa output, không suy ra từ lý thuyết rồi trình bày như đã đo. Điều chưa chạy thì ghi "chưa kiểm chứng".
- Đổi DAG, test hoặc phiên bản trong `Dockerfile` thì chạy lại, chụp output mới và cập nhật `docs/verified-outputs.md` + README.
- Mỗi DAG mới đi kèm `tests/test_<tên DAG>.py` và một dòng trong bảng chương của README.
- `airflow dags test` tạo DagRun thật trong metadata DB; test không được giả định DB sạch hoặc chia sẻ trạng thái giữa các test.
- Không đưa đường dẫn riêng (home, tên người dùng, tên máy) vào file được commit.
- Không commit `.db`, `__pycache__`, `.pytest_cache`, `.venv`.
