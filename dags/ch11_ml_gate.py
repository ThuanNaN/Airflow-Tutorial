import os
import shutil
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task

DEFAULT_THRESHOLD = 0.80  # minimum test accuracy to deploy; override with env CH11_THRESHOLD


def work_dir() -> Path:
    # shared storage for all tasks (a temp dir passed by env; in production: S3/GCS/NFS)
    path = Path(os.environ.get("CH11_WORK_DIR", "/tmp/ch11"))
    path.mkdir(parents=True, exist_ok=True)
    return path


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch11"])
def ch11_ml_gate():
    @task
    def prepare_data() -> str:
        import numpy as np
        from sklearn.datasets import make_classification
        from sklearn.model_selection import train_test_split

        X, y = make_classification(n_samples=1000, n_features=20, n_informative=5, random_state=42)
        idx = np.arange(len(X))
        train_idx, test_idx = train_test_split(idx, test_size=0.2, random_state=42, stratify=y)
        assert set(train_idx.tolist()).isdisjoint(test_idx.tolist()), "train/test rows overlap"
        path = work_dir() / "data.npz"
        np.savez(path, X_train=X[train_idx], y_train=y[train_idx], X_test=X[test_idx], y_test=y[test_idx], train_idx=train_idx, test_idx=test_idx)
        return str(path)  # XCom carries a PATH, never the arrays

    @task
    def train(data_path: str) -> str:
        import joblib
        import numpy as np
        from sklearn.linear_model import LogisticRegression

        data = np.load(data_path)
        model = LogisticRegression(max_iter=1000, random_state=42).fit(data["X_train"], data["y_train"])
        path = work_dir() / "model.joblib"
        joblib.dump(model, path)
        return str(path)

    @task
    def evaluate(model_path: str, data_path: str) -> dict:
        import joblib
        import numpy as np
        from sklearn.metrics import accuracy_score

        data = np.load(data_path)
        model = joblib.load(model_path)
        accuracy = float(accuracy_score(data["y_test"], model.predict(data["X_test"])))
        return {"accuracy": accuracy, "model_path": model_path}  # a metric and a path

    @task.branch
    def gate(metrics: dict) -> str:
        threshold = float(os.environ.get("CH11_THRESHOLD", DEFAULT_THRESHOLD))
        return "deploy" if metrics["accuracy"] >= threshold else "alert"

    @task
    def deploy(metrics: dict) -> str:
        target = work_dir() / "deployed"
        target.mkdir(exist_ok=True)
        dest = target / Path(metrics["model_path"]).name
        shutil.copy(metrics["model_path"], dest)
        return str(dest)

    @task
    def alert(metrics: dict) -> str:
        path = work_dir() / "alert.txt"
        path.write_text(f"accuracy {metrics['accuracy']:.4f} below threshold\n")
        return str(path)

    data = prepare_data()
    metrics = evaluate(train(data), data)
    chosen = gate(metrics)
    chosen >> [deploy(metrics), alert(metrics)]


ch11_ml_gate()
