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


def test_gate_deploys_when_accuracy_meets_threshold(monkeypatch, work):
    dr, states = _run(monkeypatch, 0.5)
    assert states == {"prepare_data": "success", "train": "success", "evaluate": "success", "gate": "success", "deploy": "success", "alert": "skipped"}
    deployed = list((work / "deployed").glob("*.joblib"))
    assert len(deployed) == 1
    assert not (work / "alert.txt").exists()
    metric = xcom_values(dr, "evaluate")["return_value"]
    assert 0.5 <= metric["accuracy"] <= 1.0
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
