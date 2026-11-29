# Verified outputs

Every block below was captured from a real run of `tests/run_in_container.sh <cmd>` (image `airflow-tutorial:3.4.0`, fresh container and fresh SQLite DB per command).
Structured log lines (`2026-...Z [info ...]`) are noise and are filtered with `grep` where the command shows it; nothing else is edited.

- Image: `airflow-tutorial:3.4.0` (id `sha256:3cb786f1460ba7548f4449186058be4c82e93b2ba8bc011cfd9f082862a60707`)
- Captured: 2026-11-29

## ch02 - first DAG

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
$ airflow dags test ch02_first_dag 2>&1 | grep -E 'Done\.|received|DagRun Finished' 
2026-11-29T16:21:31.986644Z [info     ] Done. Returned value was: Hello, Airflow 3! [airflow.task.operators.airflow.providers.standard.decorators.python._PythonDecoratedOperator] loc=python.py:233
received: Hello, Airflow 3!
2026-11-29T16:21:32.065826Z [info     ] Done. Returned value was: None [airflow.task.operators.airflow.providers.standard.decorators.python._PythonDecoratedOperator] loc=python.py:233
2026-11-29T16:21:32.074263Z [info     ] DagRun Finished: dag_id=ch02_first_dag, logical_date=2026-11-29 16:21:29.555875+00:00, run_id=manual__2026-11-29T16:21:30.186856+00:00, run_start_date=2026-11-29 16:21:30.217549+00:00, run_end_date=2026-11-29 16:21:32.074236+00:00, run_duration=1.856687, state=success, run_type=manual, data_interval_start=2026-11-29 16:21:29.555875+00:00, data_interval_end=2026-11-29 16:21:29.555875+00:00, [airflow.models.dagrun.DagRun] loc=dagrun.py:1449
```

```console
$ cd tests && python - <<'P' 2>&1 | grep '^STATE'
> from helpers import run_dag
> dr, s = run_dag('ch02_first_dag')
> print('STATE', dr.state)
> for k, v in sorted(s.items()): print('STATE', k, v)
> P
STATE success
STATE done success
STATE print_date success
STATE say_hello success
```

```console
$ pytest -v tests/test_ch02_first_dag.py tests/test_dags_import.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch02_first_dag.py::test_ch02_runs_and_all_tasks_succeed PASSED [ 50%]
tests/test_dags_import.py::test_dags_import_cleanly PASSED               [100%]
============================== 2 passed in 4.50s ===============================
```

## ch03 - TaskFlow and XCom

```console
$ airflow dags test ch03_taskflow_xcom 2>&1 | grep -E 'Done\.|average=|DagRun Finished'
2026-11-29T16:21:59.935934Z [info     ] Done. Returned value was: {'total': 60, 'count': 3} [airflow.task.operators.airflow.providers.standard.decorators.python._PythonDecoratedOperator] loc=python.py:233
2026-11-29T16:22:00.002235Z [info     ] Done. Returned value was: 20.0 [airflow.task.operators.airflow.providers.standard.decorators.python._PythonDecoratedOperator] loc=python.py:233
average=20 bash_last=last line
2026-11-29T16:22:00.050537Z [info     ] Done. Returned value was: None [airflow.task.operators.airflow.providers.standard.decorators.python._PythonDecoratedOperator] loc=python.py:233
2026-11-29T16:22:00.060993Z [info     ] DagRun Finished: dag_id=ch03_taskflow_xcom, logical_date=2026-11-29 16:21:57.311991+00:00, run_id=manual__2026-11-29T16:21:57.947599+00:00, run_start_date=2026-11-29 16:21:57.978705+00:00, run_end_date=2026-11-29 16:22:00.060963+00:00, run_duration=2.082258, state=success, run_type=manual, data_interval_start=2026-11-29 16:21:57.311991+00:00, data_interval_end=2026-11-29 16:21:57.311991+00:00, [airflow.models.dagrun.DagRun] loc=dagrun.py:1449
```

```console
$ cd tests && python - <<'P' 2>&1 | grep '^STATE'
> from helpers import run_dag
> dr, s = run_dag('ch03_taskflow_xcom')
> print('STATE', dr.state)
> for k, v in sorted(s.items()): print('STATE', k, v)
> P
STATE success
STATE bash_emit success
STATE extract success
STATE report success
STATE summarize success
```

```console
$ cd tests && python - <<'P' 2>&1 | grep '^XCOM'
> from helpers import run_dag, xcom_values
> dr, s = run_dag('ch03_taskflow_xcom')
> for t, keys in [('extract', ('total', 'count', 'return_value')), ('summarize', ('return_value',)), ('bash_emit', ('return_value',))]:
>     for k, v in xcom_values(dr, t, keys).items(): print('XCOM', t, k, repr(v))
> P
XCOM extract total 60
XCOM extract count 3
XCOM extract return_value {'total': 60, 'count': 3}
XCOM summarize return_value 20
XCOM bash_emit return_value 'last line'
```

```console
$ pytest -v tests/test_ch03_taskflow_xcom.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch03_taskflow_xcom.py::test_ch03_taskflow_and_xcom PASSED     [100%]
============================== 1 passed in 4.49s ===============================
```

## ch04 - branching, trigger rules, short circuit

```console
$ cd tests && python - <<'P' 2>&1 | grep '^STATE'
> from helpers import run_dag
> dr, s = run_dag('ch04_branching')
> print('STATE', dr.state)
> for k, v in sorted(s.items()): print('STATE', k, v)
> P
STATE success
STATE after_join success
STATE branch_big success
STATE branch_small skipped
STATE choose success
STATE join success
STATE load skipped
STATE notify skipped
STATE only_if_data success
```

```console
$ pytest -v tests/test_ch04_branching.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch04_branching.py::test_ch04_branching_join_and_short_circuit PASSED [100%]
============================== 1 passed in 4.41s ===============================
```

## ch05 - scheduling, backfill, assets

```console
$ airflow dags test ch05_scheduling 2026-01-01T02:00:00+00:00 2>&1 | grep -E 'DagRun Finished'
2026-11-29T16:22:56.262501Z [info     ] DagRun Finished: dag_id=ch05_scheduling, logical_date=2026-01-01 02:00:00+00:00, run_id=manual__2026-11-29T16:22:54.338239+00:00, run_start_date=2026-11-29 16:22:54.369742+00:00, run_end_date=2026-11-29 16:22:56.262462+00:00, run_duration=1.89272, state=success, run_type=manual, data_interval_start=2026-01-01 02:00:00+00:00, data_interval_end=2026-01-01 02:00:00+00:00, [airflow.models.dagrun.DagRun] loc=dagrun.py:1449
```

```console
$ cd tests && python - <<'P' 2>&1 | grep '^XCOM'
> from helpers import run_dag, xcom_values
> dr, s = run_dag('ch05_scheduling')
> for t, keys in [('show_times', ('return_value',))]:
>     for k, v in xcom_values(dr, t, keys).items(): print('XCOM', t, k, repr(v))
> P
XCOM show_times return_value {'logical_date': '2026-11-29T16:23:03.012099+00:00', 'data_interval_start': '2026-11-29T16:23:03.012099+00:00', 'data_interval_end': '2026-11-29T16:23:03.012099+00:00'}
```

```console
$ airflow dags reserialize >/dev/null 2>&1; airflow dags next-execution ch05_scheduling -n 3 2>&1 | grep -v '^20[0-9-]*T.*\['
[INFO] Please be reminded this DAG is PAUSED now.
2026-11-29T02:00:00+00:00
2026-11-30T02:00:00+00:00
2026-12-01T02:00:00+00:00
```

```console
$ airflow dags reserialize >/dev/null 2>&1; airflow backfill create --dag-id ch05_scheduling --from-date 2026-01-01 --to-date 2026-01-03 2>&1 | grep -v '^20[0-9-]*T.*\['; echo "exit code: ${PIPESTATUS[0]}"; airflow dags list-runs ch05_scheduling 2>&1 | grep -v '^20[0-9-]*T.*\['
exit code: 0
dag_id          | run_id                              | state  | run_after                 | logical_date              | start_date | end_date
================+=====================================+========+===========================+===========================+============+=========
ch05_scheduling | backfill__2026-01-02T02:00:00+00:00 | queued | 2026-01-02T02:00:00+00:00 | 2026-01-02T02:00:00+00:00 |            |         
ch05_scheduling | backfill__2026-01-01T02:00:00+00:00 | queued | 2026-01-01T02:00:00+00:00 | 2026-01-01T02:00:00+00:00 |            |         
                                                                                                                                              
```

```console
$ airflow dags reserialize >/dev/null 2>&1; airflow dags backfill ch05_scheduling 2>&1 | grep -v '^20[0-9-]*T.*\[' | grep -iE 'removed|backfill create'
airflow dags command error: argument COMMAND: Command `dags backfill` has been removed. Please use `airflow backfill create`, see help above.
```

```console
$ pytest -v tests/test_ch05_scheduling.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch05_scheduling.py::test_cron_is_trigger_timetable_with_equal_interval_bounds PASSED [ 33%]
tests/test_ch05_scheduling.py::test_asset_dags_use_asset_timetable PASSED [ 66%]
tests/test_ch05_scheduling.py::test_producer_emits_asset_event_and_consumer_run_has_no_logical_date PASSED [100%]
============================== 3 passed in 25.64s ==============================
```


## Notes found while verifying (not output blocks)

- Asset-triggered run (verified by `test_producer_emits_asset_event_and_consumer_run_has_no_logical_date`, which reserializes DAGs, runs the producer, then starts a real `airflow api-server` and `airflow scheduler` inside the container): the scheduler creates a DagRun with `run_type == asset_triggered` and `logical_date is None`. Inside the task, `get_current_context()` has NO `logical_date` key (an earlier version of the consumer that used `ctx["logical_date"]` failed with `KeyError: 'logical_date'` during development; that failure output was not recorded here), so `ctx.get("logical_date")` returns `None` and `"logical_date" in ctx` is `False`.
- `airflow dags test` is not side-effect free: it creates a real `manual__...` DagRun and task instances in the metadata DB (see the `run_id=manual__...` in the outputs above).
- `airflow dags test <dag>` with no date uses "now" as logical_date; pass an ISO date (as in the ch05 block) for a reproducible run.
- A float XCom `20.0` is read back from the metadata DB as `20` (JSON round-trip); `20 == 20.0` in Python.
- `airflow backfill create` prints nothing on stdout (exit code 0); verify with `airflow dags list-runs`. The `--to-date 2026-01-03` bound is midnight, so the 01-03 02:00 run is not created.
- XCom values in the tests are read with the public `TaskInstance.xcom_pull()` on the DagRun's task instances (REST xcomEntries was not used). The ORM `DagRun.run_type` is a plain `str`, while `ctx["dag_run"].run_type` inside a task is an enum (`.value`).
