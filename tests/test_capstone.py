import hashlib
import json
import shutil
import sys
import tempfile
from pathlib import Path

import joblib
import pandas as pd
import pytest

from helpers import DAGS, get_dag, run_dag, xcom_values

DAG_ID = "du_an_tong_hop"
sys.path.insert(0, str(DAGS))  # same import path the tasks use at run time


@pytest.fixture
def work(monkeypatch):
    d = tempfile.mkdtemp(prefix="capstone-")
    monkeypatch.setenv("CAPSTONE_WORK_DIR", d)
    monkeypatch.delenv("CAPSTONE_THRESHOLD", raising=False)
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def seed_previous(work, kind):
    """Put a 'previously deployed' model into work/deployed, built deliberately.

    better: trained on train+test rows (it has seen the test set), so it beats any fair new model.
    worse:  trained on 12 rows only.
    """
    import sentiment_helpers as sh

    train, test = sh.split(sh.make_dataset())
    fit_on = pd.concat([train, test]) if kind == "better" else train.head(12)
    model = sh.fit_pipeline(fit_on, c=1000.0 if kind == "better" else 1.0)
    dest = work / "deployed"
    dest.mkdir(parents=True)
    joblib.dump(model, dest / "model.joblib")
    return dest / "model.joblib"


def tid(dr):
    return {ti.task_id: ti for ti in dr.get_task_instances()}


def test_first_run_has_no_previous_model_and_deploys(work):
    dr, states = run_dag(DAG_ID)
    assert states == {
        "generate_data": "success", "build_features": "success", "train": "success", "evaluate": "success",
        "gate": "success", "delivery.rollback_check": "success", "delivery.deploy_model_task": "success",
        "skip_deploy": "skipped", "notify": "success",
    }
    assert str(dr.state) == "success"
    # (b) the branch chose the TaskGroup-prefixed id
    assert xcom_values(dr, "gate", ("skipmixin_key",))["skipmixin_key"] == {"followed": ["delivery.rollback_check"]}
    # (d) first-ever run: nothing to compare with, so it deploys
    decision = xcom_values(dr, "delivery.rollback_check")["return_value"]
    assert decision["action"] == "deploy" and decision["reason"] == "no_previous_model"
    assert decision["previous_accuracy"] is None
    assert (work / "deployed" / "model.joblib").exists()
    delivery = json.loads((work / "current" / "delivery.json").read_text())
    assert delivery["action"] == "deploy"
    assert delivery["run_id"] == dr.run_id  # context["dag_run"] read correctly inside the task


def test_gate_blocks_when_accuracy_below_threshold(work, monkeypatch):
    monkeypatch.setenv("CAPSTONE_THRESHOLD", "1.01")
    dr, states = run_dag(DAG_ID)
    assert states["gate"] == "success"
    assert xcom_values(dr, "gate", ("skipmixin_key",))["skipmixin_key"] == {"followed": ["skip_deploy"]}
    assert states["skip_deploy"] == "success"
    assert states["delivery.rollback_check"] == "skipped" and states["delivery.deploy_model_task"] == "skipped"
    assert states["notify"] == "success"
    assert not (work / "deployed").exists()
    assert (work / "current" / "skipped.json").exists()
    assert not (work / "current" / "delivery.json").exists()
    assert str(dr.state) == "success"


def test_rollback_check_compares_with_previously_deployed_model_before_overwrite(work):
    previous = seed_previous(work, "better")
    before = sha(previous)
    dr, states = run_dag(DAG_ID)
    assert states["delivery.rollback_check"] == "success" and states["delivery.deploy_model_task"] == "success"
    decision = xcom_values(dr, "delivery.rollback_check")["return_value"]
    new_acc = xcom_values(dr, "evaluate")["return_value"]["accuracy"]
    # the new model is compared with the PREVIOUS one, not with itself
    assert decision["new_accuracy"] == new_acc
    assert decision["previous_accuracy"] is not None and decision["previous_accuracy"] != decision["new_accuracy"]
    assert decision["previous_accuracy"] > decision["new_accuracy"]
    assert decision["action"] == "rollback" and decision["reason"] == "new_model_worse"
    # rollback path: the previously deployed file was NOT overwritten
    assert sha(previous) == before
    assert sha(previous) != sha(work / "current" / "model.joblib")
    delivery = json.loads((work / "current" / "delivery.json").read_text())
    assert delivery["action"] == "rollback"
    # the check finished before the deploy task started
    t = tid(dr)
    assert t["delivery.rollback_check"].end_date <= t["delivery.deploy_model_task"].start_date
    assert (work / "current" / "notify.txt").read_text().startswith("rollback")


def test_better_new_model_overwrites_worse_previous(work):
    previous = seed_previous(work, "worse")
    before = sha(previous)
    dr, _ = run_dag(DAG_ID)
    decision = xcom_values(dr, "delivery.rollback_check")["return_value"]
    assert decision["previous_accuracy"] < decision["new_accuracy"]
    assert decision["action"] == "deploy" and decision["reason"] == "new_model_not_worse"
    assert sha(previous) != before
    assert sha(previous) == sha(work / "current" / "model.joblib")


def test_split_has_no_row_overlap_and_accuracy_is_not_trivial(work):
    dr, _ = run_dag(DAG_ID)
    train = pd.read_csv(work / "current" / "train.csv")
    test = pd.read_csv(work / "current" / "test.csv")
    assert len(train) == 800 and len(test) == 200
    assert train["text"].is_unique and test["text"].is_unique
    assert set(train["text"]).isdisjoint(set(test["text"]))  # row level, by text
    assert set(zip(train["text"], train["label"])).isdisjoint(set(zip(test["text"], test["label"])))
    assert set(train["label"]) == set(test["label"]) == {0, 1}
    acc = xcom_values(dr, "evaluate")["return_value"]["accuracy"]
    assert 0.90 <= acc < 1.0  # range recorded in docs/verified-outputs.md


def test_accuracy_is_deterministic(work):
    dr1, _ = run_dag(DAG_ID)
    a1 = xcom_values(dr1, "evaluate")["return_value"]["accuracy"]
    shutil.rmtree(work / "deployed")
    dr2, _ = run_dag(DAG_ID)
    assert xcom_values(dr2, "evaluate")["return_value"]["accuracy"] == a1


def test_vietnamese_diacritics_survive_tokenizing(work):
    run_dag(DAG_ID)
    model = joblib.load(work / "current" / "model.joblib")
    vocab = set(model.named_steps["tfidf"].vocabulary_)
    assert {"tuyệt", "tệ", "đẹp", "thất"} <= vocab
    assert "tuyt" not in vocab and "t" not in vocab  # stripped-diacritics tokens would appear here


def test_xcom_carries_only_paths_and_metrics(work):
    seed_previous(work, "better")
    dr, states = run_dag(DAG_ID)
    seen = 0
    for task_id, state in states.items():
        if state != "success":
            continue
        value = xcom_values(dr, task_id)["return_value"]
        raw = json.dumps(value)
        assert len(raw) < 500, (task_id, raw)

        def ok(v):
            if isinstance(v, dict):
                return all(ok(x) for x in v.values())
            return v is None or isinstance(v, (str, int, float, bool))

        assert ok(value), (task_id, value)
        seen += 1
    assert seen >= 7
    assert xcom_values(dr, "train")["return_value"] == str(work / "current" / "model.joblib")


def test_dag_structure():
    dag = get_dag(DAG_ID)
    assert {"delivery.rollback_check", "delivery.deploy_model_task"} <= set(dag.task_dict)
    assert "delivery" in dag.task_group.children
