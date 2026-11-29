import json
import os
import shutil
from datetime import datetime
from pathlib import Path

from airflow.sdk import TaskGroup, dag, task

DEFAULT_THRESHOLD = 0.85  # minimum test accuracy to enter the delivery stage; override with env CAPSTONE_THRESHOLD


def work_dir() -> Path:
    path = Path(os.environ.get("CAPSTONE_WORK_DIR", "/tmp/capstone"))
    path.mkdir(parents=True, exist_ok=True)
    return path


def run_dir() -> Path:  # per-run artifacts (cleared by generate_data)
    path = work_dir() / "current"
    path.mkdir(parents=True, exist_ok=True)
    return path


def deployed_model() -> Path:  # persists across runs: this is "the previously deployed model"
    return work_dir() / "deployed" / "model.joblib"


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "capstone"])
def du_an_tong_hop():
    @task
    def generate_data() -> str:
        import sentiment_helpers as sh

        shutil.rmtree(work_dir() / "current", ignore_errors=True)
        train, test = sh.split(sh.make_dataset())
        assert set(train["text"]).isdisjoint(set(test["text"])), "train/test rows overlap"
        train.to_csv(run_dir() / "train.csv", index=False)
        test.to_csv(run_dir() / "test.csv", index=False)
        return str(run_dir())  # XCom carries a PATH

    @task
    def build_features(data_dir: str) -> str:
        import joblib
        import pandas as pd
        import sentiment_helpers as sh

        train = pd.read_csv(Path(data_dir) / "train.csv")
        vectorizer = sh.make_vectorizer().fit(train["text"])  # fitted on train rows only
        path = Path(data_dir) / "tfidf.joblib"
        joblib.dump(vectorizer, path)
        return str(path)

    @task
    def train(data_dir: str, vectorizer_path: str) -> str:
        import joblib
        import pandas as pd
        import sentiment_helpers as sh

        train_df = pd.read_csv(Path(data_dir) / "train.csv")
        vectorizer = joblib.load(vectorizer_path)
        assert len(vectorizer.vocabulary_) > 0
        model = sh.fit_pipeline(train_df)  # pipeline = TF-IDF + classifier, one deployable file
        path = Path(data_dir) / "model.joblib"
        joblib.dump(model, path)
        return str(path)

    @task
    def evaluate(model_path: str, data_dir: str) -> dict:
        import joblib
        import pandas as pd
        import sentiment_helpers as sh

        test = pd.read_csv(Path(data_dir) / "test.csv")
        return {"accuracy": sh.accuracy(joblib.load(model_path), test), "model_path": model_path}

    @task.branch
    def gate(metrics: dict) -> str:
        threshold = float(os.environ.get("CAPSTONE_THRESHOLD", DEFAULT_THRESHOLD))
        # tasks inside a TaskGroup have the group id as prefix; the branch must return the prefixed id
        return "delivery.rollback_check" if metrics["accuracy"] >= threshold else "skip_deploy"

    @task
    def skip_deploy(metrics: dict) -> str:
        path = run_dir() / "skipped.json"
        path.write_text(json.dumps({"accuracy": metrics["accuracy"]}))
        return str(path)

    metrics = evaluate(train(data_dir := generate_data(), build_features(data_dir)), data_dir)
    chosen = gate(metrics)

    with TaskGroup("delivery") as delivery:

        @task
        def rollback_check(metrics: dict) -> dict:
            """Compare the NEW model with the PREVIOUSLY deployed one, before anything is overwritten."""
            import joblib
            import pandas as pd
            import sentiment_helpers as sh

            new_acc = metrics["accuracy"]
            previous = deployed_model()
            if not previous.exists():
                return {"action": "deploy", "reason": "no_previous_model", "new_accuracy": new_acc, "previous_accuracy": None}
            test = pd.read_csv(run_dir() / "test.csv")
            prev_acc = sh.accuracy(joblib.load(previous), test)  # previous model, same held-out rows
            if new_acc < prev_acc:
                return {"action": "rollback", "reason": "new_model_worse", "new_accuracy": new_acc, "previous_accuracy": prev_acc}
            return {"action": "deploy", "reason": "new_model_not_worse", "new_accuracy": new_acc, "previous_accuracy": prev_acc}

        @task
        def deploy_model_task(metrics: dict, decision: dict, **context) -> str:
            run_id = context["dag_run"].run_id  # **context receives the context; never pass context=context
            if decision["action"] == "deploy":
                target = deployed_model()
                target.parent.mkdir(exist_ok=True)
                shutil.copy(metrics["model_path"], target)  # the only place the old model is overwritten
            record = run_dir() / "delivery.json"
            record.write_text(json.dumps({"action": decision["action"], "run_id": run_id}))
            return str(record)

        deploy = deploy_model_task(metrics, rollback_check(metrics))

    skipped = skip_deploy(metrics)

    @task(trigger_rule="none_failed_min_one_success")
    def notify(metrics: dict, **context) -> str:
        record = run_dir() / "delivery.json"
        if record.exists():
            action = json.loads(record.read_text())["action"]
            text = f"{action}: accuracy {metrics['accuracy']:.4f}\n"
        else:
            text = f"skipped: accuracy {metrics['accuracy']:.4f} below threshold\n"
        path = run_dir() / "notify.txt"
        path.write_text(text)
        return str(path)

    chosen >> [delivery, skipped]
    [deploy, skipped] >> notify(metrics)


du_an_tong_hop()
