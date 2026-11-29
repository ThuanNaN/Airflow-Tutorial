import json
import os
import shutil
import tempfile
from pathlib import Path

import numpy as np
import pytest

from helpers import run_dag, xcom_values


@pytest.fixture
def work(monkeypatch):
    d = tempfile.mkdtemp(prefix="ch11-")
    monkeypatch.setenv("CH11_WORK_DIR", d)
    yield Path(d)
    shutil.rmtree(d, ignore_errors=True)


def _run(monkeypatch, threshold):
    monkeypatch.setenv("CH11_THRESHOLD", str(threshold))
    return run_dag("ch11_ml_gate")


def test_split_has_no_overlap(monkeypatch, work):
    _run(monkeypatch, 0.5)
    data = np.load(work / "data.npz")
    train_idx, test_idx = set(data["train_idx"].tolist()), set(data["test_idx"].tolist())
    assert train_idx and test_idx
    assert train_idx.isdisjoint(test_idx)
    assert len(train_idx) + len(test_idx) == len(data["X_train"]) + len(data["X_test"]) == 1000


def test_row_level_disjointness_on_arrays_used_for_training_and_evaluation(monkeypatch, work):
    from sklearn.datasets import make_classification

    _run(monkeypatch, 0.5)
    data = np.load(work / "data.npz")
    X, y = make_classification(n_samples=1000, n_features=20, n_informative=5, random_state=42)
    # the saved arrays are exactly the rows the saved indices select from the generated data
    assert np.array_equal(data["X_train"], X[data["train_idx"]])
    assert np.array_equal(data["X_test"], X[data["test_idx"]])
    assert np.array_equal(data["y_train"], y[data["train_idx"]])
    assert np.array_equal(data["y_test"], y[data["test_idx"]])
    # no identical row (by bytes) appears in both training and evaluation arrays
    train_rows = {row.tobytes() for row in data["X_train"]}
    test_rows = {row.tobytes() for row in data["X_test"]}
    assert len(train_rows) == len(data["X_train"]) and len(test_rows) == len(data["X_test"])  # rows unique
    assert train_rows.isdisjoint(test_rows)


def test_default_threshold_deploys(monkeypatch, work):
    monkeypatch.delenv("CH11_THRESHOLD", raising=False)
    dr, states = run_dag("ch11_ml_gate")
    assert states["deploy"] == "success" and states["alert"] == "skipped"
    assert len(list((work / "deployed").glob("*.joblib"))) == 1
    assert not (work / "alert.txt").exists()
    assert str(dr.state) == "success"


def test_gate_deploys_when_accuracy_meets_threshold(monkeypatch, work):
    dr, states = _run(monkeypatch, 0.5)
    assert states == {"prepare_data": "success", "train": "success", "evaluate": "success", "gate": "success", "deploy": "success", "alert": "skipped"}
    deployed = list((work / "deployed").glob("*.joblib"))
    assert len(deployed) == 1
    assert not (work / "alert.txt").exists()
    metric = xcom_values(dr, "evaluate")["return_value"]
    # seeded and deterministic (see test_accuracy_is_deterministic); the value the lesson cites
    assert 0.8 <= metric["accuracy"] < 1.0
    assert metric["accuracy"] == pytest.approx(0.815)
    # the model is never in XCom: only paths and a number
    for task_id in ("prepare_data", "train", "evaluate", "deploy"):
        raw = json.dumps(xcom_values(dr, task_id)["return_value"])
        assert len(raw) < 500, (task_id, raw)
    assert xcom_values(dr, "train")["return_value"] == str(work / "model.joblib")


def test_gate_alerts_when_accuracy_below_threshold(monkeypatch, work):
    dr, states = _run(monkeypatch, 1.01)
    assert states == {"prepare_data": "success", "train": "success", "evaluate": "success", "gate": "success", "deploy": "skipped", "alert": "success"}
    assert not (work / "deployed").exists()
    assert (work / "alert.txt").exists()
    assert str(dr.state) == "success"


def test_accuracy_is_deterministic(monkeypatch, work):
    dr1, _ = _run(monkeypatch, 0.5)
    a1 = xcom_values(dr1, "evaluate")["return_value"]["accuracy"]
    dr2, _ = _run(monkeypatch, 0.5)
    assert xcom_values(dr2, "evaluate")["return_value"]["accuracy"] == a1
