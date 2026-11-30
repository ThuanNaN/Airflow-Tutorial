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


## ch06 - connections and variables

Environment for the commands below: `AIRFLOW_VAR_CH06_GREETING=HeLLo-World`, `AIRFLOW_VAR_CH06_DB_PASSWORD=s3cr3t-value`, `AIRFLOW_CONN_CH06_DB=postgres://tutor:pw123@db.example.com:5433/lab`.

```console
$ airflow connections get ch06_db
id   | conn_id | conn_type | description | host           | schema | login | password | port | is_encrypted | is_extra_encrypted | extra_dejson | get_uri                                       
=====+=========+===========+=============+================+========+=======+==========+======+==============+====================+==============+===============================================
None | ch06_db | postgres  | None        | db.example.com | lab    | tutor | pw123    | 5433 | True         | None               | {}           | postgres://tutor:pw123@db.example.com:5433/lab
                                                                                                                                                                                                
```

```console
$ airflow connections list
Warning: This list only includes connections stored in the metadata database. `AIRFLOW_CONN_*` environment variables may also define connections -- including ones that override a database entry with 
the same ID -- that will not appear here.

No data found
```

```console
$ airflow variables get ch06_greeting
HeLLo-World
```

```console
$ airflow variables get ch06_db_password
s3cr3t-value
```

```console
$ airflow variables list
Warning: This list only includes variables stored in the metadata database. `AIRFLOW_VAR_*` environment variables may also define variables -- including ones that override a database entry with the 
same ID -- that will not appear here.

No data found
```

```console
$ airflow dags test ch06_connections_variables 2>&1 | grep -E "variable   :|variable :|connection password|Done. Returned" | sed -E "s/ \[airflow[^]]*\] loc=.*//"
normal variable   : HeLLo-World
password variable : s3cr3t-value
connection password: pw123
2026-11-29T16:31:54.121800Z [info     ] Done. Returned value was: None
2026-11-29T16:31:54.162317Z [info     ] Done. Returned value was: {'from_env': 'HeLLo-World', 'default_form': 'fallback', 'missing_raises': 'AirflowRuntimeError:VARIABLE_NOT_FOUND'}
2026-11-29T16:31:54.215384Z [info     ] Done. Returned value was: HeLLo-World
2026-11-29T16:31:54.251851Z [info     ] Done. Returned value was: {'conn_type': 'postgres', 'host': 'db.example.com', 'port': 5433, 'login': 'tutor', 'schema': 'lab', 'has_password': True}
```
```console
$ pytest -v tests/test_ch06_connections_variables.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch06_connections_variables.py::test_env_variable_template_and_connection PASSED [ 33%]
tests/test_ch06_connections_variables.py::test_variable_is_not_in_database PASSED [ 66%]
tests/test_ch06_connections_variables.py::test_cli_reads_env_connection PASSED [100%]
============================== 3 passed in 6.98s ===============================
```

Signature, exception text and `airflow.sdk` import attempts (throwaway script run in the container, log lines filtered with grep, printed lines unedited):

```text
inspect.signature(Variable.get) -> (key: 'str', default: 'Any' = NOTSET, deserialize_json: 'bool' = False)
type: airflow.sdk.exceptions.AirflowRuntimeError
str(e): VARIABLE_NOT_FOUND: {'message': 'Variable ch06_missing not found'}
repr(e): AirflowRuntimeError("VARIABLE_NOT_FOUND: {'message': 'Variable ch06_missing not found'}")
e.error: ErrorResponse(error=<ErrorType.VARIABLE_NOT_FOUND: 'VARIABLE_NOT_FOUND'>, detail={'message': 'Variable ch06_missing not found'}, type='ErrorResponse')
from airflow.sdk import Pool: ImportError: cannot import name 'Pool' from 'airflow.sdk' (/home/airflow/.local/lib/python3.13/site-packages/airflow/sdk/__init__.py)
from airflow.sdk import BaseNotifier: OK
from airflow.sdk import Notifier: ImportError: cannot import name 'Notifier' from 'airflow.sdk' (/home/airflow/.local/lib/python3.13/site-packages/airflow/sdk/__init__.py)
from airflow.sdk import BaseHook: OK
from airflow.sdk import Variable: OK
from airflow.sdk import Connection: OK
```

## ch08 - pools and concurrency

Output of a small script (a throwaway `tests/_rec.py`, not committed) that used the same `real_scheduler()` helper as the tests: it set the pool, started a real `airflow api-server` + `airflow scheduler`, triggered the DAG with `airflow dags trigger`, then read each task instance's `start_date`/`end_date` from the metadata DB (shown as seconds after the first start). Task bodies sleep 3 s (`HOLD_SECONDS`).

```console
$ airflow pools set ch08_pool 1 "one slot"
Pool ch08_pool created
$ airflow pools list
pool         | slots | description  | include_deferred | team_name
=============+=======+==============+==================+==========
default_pool | 128   | Default pool | False            | None     
ch08_pool    | 1     | one slot     | False            | None     
                                                                  
$ airflow pools get ch08_pool
pool      | slots | description | include_deferred | team_name
==========+=======+=============+==================+==========
ch08_pool | 1     | one slot    | False            | None     
                                                              
```

```text
# real scheduler, ch08_pools, pool slots=1
work_a   pool=ch08_pool     start=+  0.0s end=+  4.7s state=success
work_b   pool=ch08_pool     start=+  5.1s end=+  8.2s state=success
work_c   pool=ch08_pool     start=+  9.1s end=+ 12.1s state=success
max concurrent task instances: 1

# real scheduler, ch08_pools, pool slots=3 (control)
work_a   pool=ch08_pool     start=+  0.0s end=+  3.1s state=success
work_b   pool=ch08_pool     start=+  0.0s end=+  3.1s state=success
work_c   pool=ch08_pool     start=+  0.0s end=+  3.1s state=success
max concurrent task instances: 3

# real scheduler, ch08_max_active (max_active_tasks=2, default_pool)
work_0   pool=default_pool  start=+  0.0s end=+  3.1s state=success
work_1   pool=default_pool  start=+  0.0s end=+  3.1s state=success
work_2   pool=default_pool  start=+  4.0s end=+  7.1s state=success
work_3   pool=default_pool  start=+  4.0s end=+  7.1s state=success
max concurrent task instances: 2
```

`airflow dags test` (in-process) on the same DAG, with the pool at 1 slot and then at 3 slots:

```text
# airflow dags test (in-process), ch08_pools, pool slots=1
work_a   pool=ch08_pool     start=+  0.0s end=+  4.5s state=success
work_b   pool=ch08_pool     start=+  4.5s end=+  7.6s state=success
work_c   pool=ch08_pool     start=+  7.6s end=+ 10.7s state=success
max concurrent task instances: 1

# airflow dags test (in-process), ch08_pools, pool slots=3 (control)
work_a   pool=ch08_pool     start=+  0.0s end=+  4.4s state=success
work_c   pool=ch08_pool     start=+  4.4s end=+  7.5s state=success
work_b   pool=ch08_pool     start=+  7.5s end=+ 10.6s state=success
max concurrent task instances: 1
```

```console
$ pytest -v tests/test_ch08_pools.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch08_pools.py::test_pool_cli_set_get_list PASSED              [ 16%]
tests/test_ch08_pools.py::test_pool_of_one_slot_serialises_tasks_under_real_scheduler PASSED [ 33%]
tests/test_ch08_pools.py::test_control_pool_of_three_slots_allows_overlap PASSED [ 50%]
tests/test_ch08_pools.py::test_max_active_tasks_caps_dag_concurrency PASSED [ 66%]
tests/test_ch08_pools.py::test_dag_level_parameter_name PASSED           [ 83%]
tests/test_ch08_pools.py::test_dags_test_runs_tasks_one_by_one_regardless_of_pool PASSED [100%]
======================== 6 passed in 108.21s (0:01:48) =========================
```

## ch09 - testing and debugging DAGs

```console
$ airflow tasks clear --help | head -3
Usage: airflow tasks clear [-h] [-B BUNDLE_NAME] [-R] [-d] [-e END_DATE] [-f]
                           [-r] [-s START_DATE] [-t TASK_REGEX] [-u] [-v] [-y]
                           dag_id
[exit code: 0]
```

```console
$ airflow tasks clear ch09_testing -t extract -d 2025-01-02

airflow command error: unrecognized arguments: 2025-01-02, see help above.
Usage: airflow [-h] GROUP_OR_COMMAND ...

Positional Arguments:
  GROUP_OR_COMMAND

    Groups
      assets            Manage assets
      aws-auth-manager  Manage resources used by AWS auth manager
      backfill          Manage backfills
      celery            Celery components
      config            View configuration
      connections       Manage connections
      dags              Manage DAGs
      db                Database operations
      db-manager        Manage externally connected database managers
      fab-db            Manage FAB
      jobs              Manage jobs
      kubernetes        Tools to help run the KubernetesExecutor
      partitions        Manage Dag run partition metadata
      pools             Manage pools
      providers         Display providers
      roles             Manage roles
      state-store       Manage task and asset state storage
      tasks             Manage tasks
      teams             Manage teams
      users             Manage users
      variables         Manage variables

    Commands:
      api-server        Start an Airflow API server instance
      cheat-sheet       Display cheat sheet
      dag-processor     Start a dag processor instance
      info              Show information about current Airflow and environment
      kerberos          Start a kerberos ticket renewer
      permissions-cleanup
                        Clean up DAG permissions in Flask-AppBuilder tables
      plugins           Dump information about loaded plugins
      rotate-fernet-key
                        Rotate encrypted connection credentials and variables
      scheduler         Start a scheduler instance
      standalone        Run an all-in-one copy of Airflow
      sync-perm         Update permissions for existing roles and optionally
                        DAGs
      triggerer         Start a triggerer instance
      version           Show the version

Options:
  -h, --help            show this help message and exit
[exit code: 2]
```

```console
$ airflow tasks test ch09_testing extract 2026-01-02 2>&1 | grep -E "Done. Returned|ERROR|Error" | sed -E "s/ \[airflow[^]]*\] loc=.*//"
2026-11-29T16:45:00.721250Z [info     ] Done. Returned value was: 4   
```

```console
$ airflow tasks test ch09_testing extract 2026-01-02 >/dev/null 2>&1; airflow dags list-runs ch09_testing
No data found
```

```console
$ airflow dags test ch09_testing 2026-01-02 >/dev/null 2>&1; airflow dags list-runs ch09_testing
dag_id       | run_id                                   | state   | run_after                        | logical_date              | start_date                       | end_date                        
=============+==========================================+=========+==================================+===========================+==================================+=================================
ch09_testing | manual__2026-11-29T16:45:11.465893+00:00 | success | 2026-11-29T16:45:11.465893+00:00 | 2026-01-02T00:00:00+00:00 | 2026-11-29T16:45:11.501103+00:00 | 2026-11-29T16:45:13.410589+00:00
                                                                                                                                                                                                      
```

```console
$ AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/repo/broken_dags airflow dags reserialize >/dev/null 2>&1; AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/repo/broken_dags airflow dags list-import-errors
bundle_name | filepath            | error                                                                          
============+=====================+================================================================================
dags-folder | broken_syntax.py    | Traceback (most recent call last):                                             
            |                     |   File "<frozen importlib._bootstrap_external>", line 1091, in source_to_code  
            |                     |   File "<frozen importlib._bootstrap>", line 488, in _call_with_frames_removed 
            |                     |   File "/opt/airflow/repo/broken_dags/broken_syntax.py", line 7                
            |                     |     message = "unterminated string                                             
            |                     |               ^                                                                
            |                     | SyntaxError: unterminated string literal (detected at line 7)                  
            |                     |                                                                                
dags-folder | broken_nameerror.py | Traceback (most recent call last):                                             
            |                     |   File "<frozen importlib._bootstrap>", line 488, in _call_with_frames_removed 
            |                     |   File "/opt/airflow/repo/broken_dags/broken_nameerror.py", line 5, in <module>
            |                     |     @dag(schedule=None)                                                        
            |                     |      ^^^                                                                       
            |                     | NameError: name 'dag' is not defined                                           
            |                     |                                                                                
                                                                                                                   
[exit code: 1]
```

```console
$ python <throwaway script: sys.path.insert(0, "dags"); import ch09_testing as m; print(type(m.transform).__name__, callable(m.transform.function)); print(m.transform.function(4)); print(m.extract.function())>
_TaskDecorator True
transform.function(4) -> 17
extract.function() -> 4
```

```console
$ pytest -v tests/test_ch09_testing.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch09_testing.py::test_dagbag_has_no_import_errors_for_real_dags PASSED [ 12%]
tests/test_ch09_testing.py::test_dagbag_include_examples_kwarg_is_gone PASSED [ 25%]
tests/test_ch09_testing.py::test_dagbag_reports_deliberately_broken_dag_outside_dags_folder PASSED [ 37%]
tests/test_ch09_testing.py::test_cli_list_import_errors_for_broken_dag_folder PASSED [ 50%]
tests/test_ch09_testing.py::test_task_function_attribute_runs_body_without_airflow PASSED [ 62%]
tests/test_ch09_testing.py::test_dag_test_creates_dag_run_and_succeeds PASSED [ 75%]
tests/test_ch09_testing.py::test_cli_tasks_test_runs_single_task PASSED  [ 87%]
tests/test_ch09_testing.py::test_tasks_clear_flags_downstream_vs_dates PASSED [100%]
============================== 8 passed in 17.54s ==============================
```

## ch10 - callbacks and notifiers

Output of a throwaway script (`tests/_tmp.py`, not committed) using the same helpers as the tests (log lines and tracebacks filtered out with grep; the printed lines are unedited). The callbacks write a JSON file with the context keys they received (`json.dumps` of sorted keys).

```text
# airflow.sdk dag.test() (in-process), CH10_OUT_DIR=/tmp/ch10dt, DAG ch10_callbacks
task states: {'boom': 'failed'} | run state: failed
dag.json {"kind": "dag", "context_keys": ["conn", "dag", "dag_run", "data_interval_end", "data_interval_start", "ds", "ds_nodash", "inlet_events", "inlets", "logical_date", "macros", "map_index_template", "outlet_events", "outlets", "params", "partition_date", "partition_key", "prev_data_interval_end_success", "prev_data_interval_start_success", "prev_end_date_success", "prev_start_date_success", "reason", "run_id", "task", "task_instance", "task_instance_key_str", "task_reschedule_count", "task_state_store", "ti", "triggering_asset_events", "ts", "ts_nodash", "ts_nodash_with_tz", "var"], "has_ti": true, "ti_task_id": "boom", "dag_id": "ch10_callbacks", "exception": "None", "reason": "task_failure"}
task.json {"kind": "task", "context_keys": ["conn", "dag", "dag_run", "data_interval_end", "data_interval_start", "ds", "ds_nodash", "exception", "inlet_events", "inlets", "logical_date", "macros", "map_index_template", "outlet_events", "outlets", "params", "partition_date", "partition_key", "prev_data_interval_end_success", "prev_data_interval_start_success", "prev_end_date_success", "prev_start_date_success", "run_id", "task", "task_instance", "task_instance_key_str", "task_reschedule_count", "task_state_store", "templates_dict", "ti", "triggering_asset_events", "ts", "ts_nodash", "ts_nodash_with_tz", "var"], "has_ti": true, "ti_task_id": "boom", "dag_id": "ch10_callbacks", "exception": "ValueError('forced failure for the callback demo')", "reason": null}

# real api-server + scheduler + dag-processor, DAG ch10_callbacks, CH10_OUT_DIR=/tmp/ch10real
run state: failed | task states: {'boom': 'failed'}
dag.json {"kind": "dag", "context_keys": ["conn", "dag", "dag_run", "inlet_events", "inlets", "macros", "map_index_template", "outlet_events", "outlets", "params", "partition_date", "partition_key", "prev_end_date_success", "prev_start_date_success", "reason", "run_id", "task", "task_instance", "task_instance_key_str", "task_reschedule_count", "task_state_store", "ti", "triggering_asset_events", "var"], "has_ti": true, "ti_task_id": "boom", "dag_id": "ch10_callbacks", "exception": "None", "reason": "task_failure"}
task.json {"kind": "task", "context_keys": ["conn", "dag", "dag_run", "exception", "inlet_events", "inlets", "macros", "map_index_template", "outlet_events", "outlets", "params", "partition_date", "partition_key", "prev_end_date_success", "prev_start_date_success", "run_id", "task", "task_instance", "task_instance_key_str", "task_reschedule_count", "task_state_store", "templates_dict", "ti", "triggering_asset_events", "var"], "has_ti": true, "ti_task_id": "boom", "dag_id": "ch10_callbacks", "exception": "ValueError('forced failure for the callback demo')", "reason": null}

# FileNotifier (BaseNotifier subclass), DAG ch10_notifier, dag.test()
task states: {'boom': 'failed'}
notifier.json {"message": "ch10_notifier failed: boom"}

# importability with warnings turned into errors
OK   from airflow.sdk import BaseNotifier
OK   from airflow.providers.slack.notifications.slack import SlackNotifier
OK   from airflow.providers.smtp.notifications.smtp import SmtpNotifier
FAIL from airflow.notifications.basenotifier import BaseNotifier -> DeprecatedImportWarning The `airflow.notifications.basenotifier.BaseNotifier` attribute is deprecated. Please use `'airflow.sdk.bases.notifier.BaseNotifier'`.
```

```console
$ pytest -v tests/test_ch10_callbacks.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch10_callbacks.py::test_callbacks_fire_on_forced_failure_in_process PASSED [ 33%]
tests/test_ch10_callbacks.py::test_callbacks_fire_under_real_scheduler_and_dag_processor PASSED [ 66%]
tests/test_ch10_callbacks.py::test_notifier_class_is_callable_callback_with_templated_message PASSED [100%]
============================== 3 passed in 27.36s ==============================
```

## ch11 - ML quality gate

Output of a throwaway script (`tests/_tmp.py`, not committed) that runs `dag.test()` three times with a fresh work dir; log lines filtered out with grep, printed lines unedited. Model: `LogisticRegression`, data: `make_classification(n_samples=1000, n_features=20, n_informative=5, random_state=42)`, 80/20 split.

```text
# CH11_THRESHOLD=(unset, default 0.80)
states: {'alert': 'skipped', 'deploy': 'success', 'evaluate': 'success', 'gate': 'success', 'prepare_data': 'success', 'train': 'success'}
evaluate XCom: {'accuracy': 0.815, 'model_path': '/tmp/tmpq0pf2n0r/model.joblib'}
files under work dir: ['data.npz', 'deployed/model.joblib', 'model.joblib']
train rows: 800 test rows: 200 overlap: 0

# CH11_THRESHOLD=0.5
states: {'alert': 'skipped', 'deploy': 'success', 'evaluate': 'success', 'gate': 'success', 'prepare_data': 'success', 'train': 'success'}
evaluate XCom: {'accuracy': 0.815, 'model_path': '/tmp/tmp1wycw_56/model.joblib'}
files under work dir: ['data.npz', 'deployed/model.joblib', 'model.joblib']
train rows: 800 test rows: 200 overlap: 0

# CH11_THRESHOLD=1.01
states: {'alert': 'success', 'deploy': 'skipped', 'evaluate': 'success', 'gate': 'success', 'prepare_data': 'success', 'train': 'success'}
evaluate XCom: {'accuracy': 0.815, 'model_path': '/tmp/tmp0uh8ldoa/model.joblib'}
files under work dir: ['alert.txt', 'data.npz', 'model.joblib']
train rows: 800 test rows: 200 overlap: 0

```

```console
$ pytest -v tests/test_ch11_ml_gate.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_ch11_ml_gate.py::test_split_has_no_overlap PASSED             [ 25%]
tests/test_ch11_ml_gate.py::test_gate_deploys_when_accuracy_meets_threshold PASSED [ 50%]
tests/test_ch11_ml_gate.py::test_gate_alerts_when_accuracy_below_threshold PASSED [ 75%]
tests/test_ch11_ml_gate.py::test_accuracy_is_deterministic PASSED        [100%]
============================== 4 passed in 7.46s ===============================
```

## capstone - sentiment pipeline `du_an_tong_hop`

Output of a throwaway script (`tests/_tmp.py`, not committed) that runs `dag.test()` once per scenario with a fresh `CAPSTONE_WORK_DIR`; log lines filtered out with grep, printed lines unedited. Data: 1000 unique synthetic Vietnamese review sentences (diacritics kept; tokenizer is sklearn's Unicode-aware default), `numpy.random.RandomState(42)`, ~3% flipped labels, 80/20 stratified split by row; model: TF-IDF + `LogisticRegression`. Default threshold `0.85`.

```text
# first run, no previous model, default threshold
states: {'build_features': 'success', 'delivery.deploy_model_task': 'success', 'delivery.rollback_check': 'success', 'evaluate': 'success', 'gate': 'success', 'generate_data': 'success', 'notify': 'success', 'skip_deploy': 'skipped', 'train': 'success'} run: success
evaluate XCom: {'accuracy': 0.925, 'model_path': '/tmp/tmp11tpgucu/current/model.joblib'}
gate followed: {'followed': ['delivery.rollback_check']}
rollback_check XCom: {'action': 'deploy', 'reason': 'no_previous_model', 'new_accuracy': 0.925, 'previous_accuracy': None}
notify.txt: 'deploy: accuracy 0.9250\n'
files: ['current/delivery.json', 'current/model.joblib', 'current/notify.txt', 'current/test.csv', 'current/tfidf.joblib', 'current/train.csv', 'deployed/model.joblib']
train rows: 800 test rows: 200 overlapping texts: 0

# previous model is better (trained on train+test rows)
states: {'build_features': 'success', 'delivery.deploy_model_task': 'success', 'delivery.rollback_check': 'success', 'evaluate': 'success', 'gate': 'success', 'generate_data': 'success', 'notify': 'success', 'skip_deploy': 'skipped', 'train': 'success'} run: success
evaluate XCom: {'accuracy': 0.925, 'model_path': '/tmp/tmpbaue_a2i/current/model.joblib'}
gate followed: {'followed': ['delivery.rollback_check']}
rollback_check XCom: {'action': 'rollback', 'reason': 'new_model_worse', 'new_accuracy': 0.925, 'previous_accuracy': 0.955}
notify.txt: 'rollback: accuracy 0.9250\n'
files: ['current/delivery.json', 'current/model.joblib', 'current/notify.txt', 'current/test.csv', 'current/tfidf.joblib', 'current/train.csv', 'deployed/model.joblib']
train rows: 800 test rows: 200 overlapping texts: 0

# previous model is worse (trained on 12 rows)
states: {'build_features': 'success', 'delivery.deploy_model_task': 'success', 'delivery.rollback_check': 'success', 'evaluate': 'success', 'gate': 'success', 'generate_data': 'success', 'notify': 'success', 'skip_deploy': 'skipped', 'train': 'success'} run: success
evaluate XCom: {'accuracy': 0.925, 'model_path': '/tmp/tmpjaa9plc7/current/model.joblib'}
gate followed: {'followed': ['delivery.rollback_check']}
rollback_check XCom: {'action': 'deploy', 'reason': 'new_model_not_worse', 'new_accuracy': 0.925, 'previous_accuracy': 0.495}
notify.txt: 'deploy: accuracy 0.9250\n'
files: ['current/delivery.json', 'current/model.joblib', 'current/notify.txt', 'current/test.csv', 'current/tfidf.joblib', 'current/train.csv', 'deployed/model.joblib']
train rows: 800 test rows: 200 overlapping texts: 0

# CAPSTONE_THRESHOLD=1.01
states: {'build_features': 'success', 'delivery.deploy_model_task': 'skipped', 'delivery.rollback_check': 'skipped', 'evaluate': 'success', 'gate': 'success', 'generate_data': 'success', 'notify': 'success', 'skip_deploy': 'success', 'train': 'success'} run: success
evaluate XCom: {'accuracy': 0.925, 'model_path': '/tmp/tmp1y_4xp71/current/model.joblib'}
gate followed: {'followed': ['skip_deploy']}
notify.txt: 'skipped: accuracy 0.9250 below threshold\n'
files: ['current/model.joblib', 'current/notify.txt', 'current/skipped.json', 'current/test.csv', 'current/tfidf.joblib', 'current/train.csv']
train rows: 800 test rows: 200 overlapping texts: 0
```

Recorded ranges: accuracy on the 200 held-out rows is `0.925` on every run (deterministic); the test asserts `0.90 <= accuracy < 1.0`. Leaky reference model (trained on train+test rows) scores `0.955`; a 12-row model scores `0.495`.

```console
$ pytest -v tests/test_capstone.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_capstone.py::test_first_run_has_no_previous_model_and_deploys PASSED [ 11%]
tests/test_capstone.py::test_gate_blocks_when_accuracy_below_threshold PASSED [ 22%]
tests/test_capstone.py::test_rollback_check_compares_with_previously_deployed_model_before_overwrite PASSED [ 33%]
tests/test_capstone.py::test_better_new_model_overwrites_worse_previous PASSED [ 44%]
tests/test_capstone.py::test_split_has_no_row_overlap_and_accuracy_is_not_trivial PASSED [ 55%]
tests/test_capstone.py::test_accuracy_is_deterministic PASSED            [ 66%]
tests/test_capstone.py::test_vietnamese_diacritics_survive_tokenizing PASSED [ 77%]
tests/test_capstone.py::test_xcom_carries_only_paths_and_metrics PASSED  [ 88%]
tests/test_capstone.py::test_dag_structure PASSED                        [100%]
============================== 9 passed in 9.86s ===============================
```

## broken-dags - "AI gets it wrong" files in `broken_dags/`

Commands run inside `tests/run_in_container.sh bash <script>`; a one-file temp dir is used as the DAG folder so each run sees only the file under test. Lines starting with a timestamp (`...Z [info`) were filtered out; nothing else is edited.

```console
$ AIRFLOW__CORE__DAGS_FOLDER=<dir containing only broken_reserved_kwarg.py> airflow dags test broken_reserved_kwarg 2>&1 | grep -E '^(ValueError|airflow.sdk.exceptions)|DagRun failed'
ValueError: The key 'logical_date' in args is a part of kwargs and therefore reserved.
DagRun failed
exit code: 1
$ AIRFLOW__CORE__DAGS_FOLDER=<dir containing only broken_branch_prefix.py> airflow dags test broken_branch_prefix 2>&1 | grep -E '^(ValueError|airflow.sdk.exceptions)|DagRun failed'
airflow.sdk.exceptions.AirflowException: 'branch_task_ids' must contain only valid task_ids. Invalid tasks found: {'deploy_model_task'}.
nameerror import_errors last line: ["NameError: name 'dag' is not defined"]
syntax import_errors last line: ['SyntaxError: unterminated string literal (detected at line 7)']
dup task ids: ['extract', 'extract__1']
warn captured_warnings entry: deprecated_import.py:4: airflow.utils.deprecation_tools.DeprecatedImportWarning: The `airflow.decorators.dag` attribute is deprecated. Please use `'airflow.sdk.dag'`.
warn captured_warnings entry: deprecated_import.py:4: airflow.utils.deprecation_tools.DeprecatedImportWarning: The `airflow.decorators.task` attribute is deprecated. Please use `'airflow.sdk.task'`.
```

The `warn` lines were printed twice by this script (the two distinct messages are shown once; the test asserts both messages are in `bag.captured_warnings`).

Asset-triggered consumer reading `ctx["logical_date"]` (`broken_dags/broken_asset_logical_date.py`), verified under a real `airflow api-server` + `airflow scheduler` (not just parsing): the scheduler created an `asset_triggered` DagRun, the task ended `failed`, and the structured task-log record carried this error detail (copied from the failing-run output during development; `test_asset_triggered_run_has_no_logical_date_key` asserts the pair on every run):

```text
error_detail=[{'exc_type': 'KeyError', 'exc_value': "'logical_date'", ...
```

```console
$ pytest -v tests/test_broken.py 2>&1 | grep -E 'PASSED|FAILED|passed|failed'
tests/test_broken.py::test_missing_dag_import_is_a_name_error PASSED     [ 14%]
tests/test_broken.py::test_syntax_error_file PASSED                      [ 28%]
tests/test_broken.py::test_reserved_kwarg_positional_collision PASSED    [ 42%]
tests/test_broken.py::test_branch_without_group_prefix PASSED            [ 57%]
tests/test_broken.py::test_same_task_called_twice_gets_suffixed_id PASSED [ 71%]
tests/test_broken.py::test_deprecated_import_is_caught_by_captured_warnings PASSED [ 85%]
tests/test_broken.py::test_asset_triggered_run_has_no_logical_date_key PASSED [100%]
============================== 7 passed in 38.83s ==============================
```

### capstone and broken-dags notes

- Branch XCom: a `@task.branch` pushes no `return_value` XCom in 3.4.0 (`xcom_pull` returned `None`); the chosen ids are in the `skipmixin_key` XCom (`{'followed': ['delivery.rollback_check']}`), which is what the tests assert. Because only the group's root (`delivery.rollback_check`) is directly downstream of `gate`, that is the id the gate returns; `delivery.deploy_model_task` is not a valid return value there.
- Reserved kwarg: declaring `def show(logical_date)` is NOT enough. Calling `show(logical_date="...")` ran fine (state `success`, returned `2025-01-01`); the `ValueError` appears only when the argument is passed positionally (`show("2025-01-01")`), because `KeywordParameters.determine` rejects an args name that is also a context key.
- Running a broken DAG: in-process `dag.test()` on a DagBag pointed at `broken_dags/` raised `AirflowException: Cannot create DagRun for DAG broken_branch_prefix because the dag is not serialized` (it is outside the configured DAG folder), so the run-time cases use `airflow dags test` in a subprocess with `AIRFLOW__CORE__DAGS_FOLDER` set to a temp dir.
- `tests/run_in_container.sh` was not changed; no `sys.path` tweaks were needed: `dags/sentiment_helpers/` is imported by the tasks because Airflow puts the DAG folder on `sys.path`. The helper contains neither the word "airflow" nor "dag", so the DagBag safe-mode scan skips it; `tests/test_dags_import.py` still passes.

Full suite: `tests/run_in_container.sh pytest -q tests` -> `49 passed in 251.26s (0:04:11)`, no warnings.

## Notes found while verifying (not output blocks)

- Asset-triggered run (verified by `test_producer_emits_asset_event_and_consumer_run_has_no_logical_date`, which reserializes DAGs, runs the producer, then starts a real `airflow api-server` and `airflow scheduler` inside the container): the scheduler creates a DagRun with `run_type == asset_triggered` and `logical_date is None`. Inside the task, `get_current_context()` has NO `logical_date` key (an earlier version of the consumer that used `ctx["logical_date"]` failed with `KeyError: 'logical_date'` during development; that failure was later verified under a real scheduler; see the broken-dags section above, whose record of the error detail was copied during development and is truncated), so `ctx.get("logical_date")` returns `None` and `"logical_date" in ctx` is `False`.
- `airflow dags test` is not side-effect free: it creates a real `manual__...` DagRun and task instances in the metadata DB (see the `run_id=manual__...` in the outputs above).
- `airflow dags test <dag>` with no date uses "now" as logical_date; pass an ISO date (as in the ch05 block) for a reproducible run.
- A float XCom `20.0` is read back from the metadata DB as `20` (JSON round-trip); `20 == 20.0` in Python.
- `airflow backfill create` prints nothing on stdout (exit code 0); verify with `airflow dags list-runs`. The `--to-date 2026-01-03` bound is midnight, so the 01-03 02:00 run is not created.
- XCom values in the tests are read with the public `TaskInstance.xcom_pull()` on the DagRun's task instances (REST xcomEntries was not used). The ORM `DagRun.run_type` is a plain `str`, while `ctx["dag_run"].run_type` inside a task is an enum (`.value`).

### ch06 notes

- Variable lookup: the value is supplied only by `AIRFLOW_VAR_CH06_GREETING`; `test_variable_is_not_in_database` asserts the metadata DB has no `ch06_greeting` row. `airflow variables list` and `airflow connections list` print a warning that env-defined entries are not listed, then `No data found`; `airflow variables get` / `airflow connections get` do resolve env-defined entries.
- `{{ var.value.ch06_greeting }}` resolves from the env var too (returned `HeLLo-World`). The old lesson's claim that the template reads the DB only is wrong.
- `airflow.sdk.Variable.get` signature in 3.4.0: `(key, default=NOTSET, deserialize_json=False)`; the old `default_var=` keyword does not exist on this class. `Variable.get("missing")` inside a task raises `airflow.sdk.exceptions.AirflowRuntimeError` (an `Exception` subclass, not `KeyError`), error code `VARIABLE_NOT_FOUND`, message `VARIABLE_NOT_FOUND: {'message': 'Variable ch06_missing not found'}` (recorded above); the same exception type was seen when called outside a task. `default="fallback"` returns the default. (The review saw `KeyError` with the legacy `airflow.models.Variable`; that class was not tested here.)
- Connection API: `from airflow.sdk import BaseHook` then `BaseHook.get_connection("ch06_db")` imports warning-free (guarded by `test_dags_import`). `airflow.sdk.Connection` exposes `Connection.get(conn_id)`; only `BaseHook.get_connection` is used in the DAG. Per the import attempts above, `from airflow.sdk import Pool` and `Notifier` fail with ImportError, while `BaseNotifier`, `BaseHook`, `Variable`, `Connection` import.
- Masking: under `airflow dags test` (in-process) and via the CLI, NOTHING was masked: the variable whose name contains `password` and the connection password were printed in clear. The `airflow connections get` table shows `password` (`pw123`) and `get_uri` in clear. Masking under a real scheduler/worker run was NOT verified, so no claim is made about it.

### ch08 notes

- Pool enforcement was observed ONLY under a real scheduler. `airflow dags test` ran the three tasks strictly one after another even when the pool had 3 slots, so it neither shows nor proves pool slot limits; use a real scheduler (or the control run) to demonstrate pools.
- Under the real scheduler, a 1-slot pool gave non-overlapping `[start_date, end_date]` intervals (max concurrency 1); the same DAG with a 3-slot pool had all three tasks starting together (max concurrency 3). The tests assert both, from the metadata DB. A first run of the test with `pool=` removed from the DAG failed with an overlap assertion (RED).
- `max_active_tasks=2` (DAG parameter, not `max_active_tasks_per_dag`) kept at most 2 of 4 tasks running at once (max concurrency 2, second pair started ~4 s later). `get_dag("ch08_max_active").max_active_tasks == 2`.
- The pool of one slot shows a gap of ~0.4-0.9 s between one task's end and the next start (scheduling latency); the numbers vary run to run.
- `airflow pools set` prints `Pool ch08_pool created`; `airflow pools list/get` print the table above (columns `pool | slots | description | include_deferred | team_name`).

### ch09 notes

- Re-recorded in Task 4: `broken_dags/` now holds several deliberately broken DAGs, so the `list-import-errors` block above lists two files (`broken_syntax.py` and `broken_nameerror.py`); `test_dagbag_reports_deliberately_broken_dag_outside_dags_folder` now loads the single file `broken_dags/broken_syntax.py`.

- `DagBag(dag_folder=..., include_examples=False)` raises `TypeError` mentioning `include_examples` (asserted); `DagBag(dag_folder=...)` works and exposes `import_errors` and `dags`.
- Unit-testing a `@task`: the decorated object has a `.function` attribute holding the plain function in 3.4.0 (`transform.function(4) == 17`), no scheduler or DB needed. The DAG's `task_dict["transform"].python_callable(4)` also works.
- `airflow dags test` creates a real `manual__...` DagRun (listed by `dags list-runs`); `airflow tasks test` ran the task (`Done. Returned value was: 4`) but `dags list-runs` still printed `No data found`, i.e. no DagRun was listed afterwards (in this fresh DB).
- `airflow dags list-import-errors` exits with code 1 when there are import errors (the table is on stdout); it needs `airflow dags reserialize` first. The broken file lives in `broken_dags/`, loaded explicitly by pointing `AIRFLOW__CORE__DAGS_FOLDER` / `DagBag(dag_folder=...)` at it; `dags/` stays warning- and error-free.
- `airflow tasks clear`: `-d` is `--downstream` (a flag, takes no value), dates are `-s/--start-date` and `-e/--end-date`; `-d 2025-01-02` fails with `unrecognized arguments: 2025-01-02` and exit code 2 (the error is followed by the global help text). Real usage line is in the first block.

### ch10 notes

- Both the task-level callback (set through `default_args={"on_failure_callback": ...}`) and the DAG-level `on_failure_callback` fired on a forced failure, in-process (`dag.test()`) and under a real api-server + scheduler + dag-processor. Evidence is the JSON files the callbacks wrote and the metadata DB states (task `failed`, run `failed`), not log text.
- Task-level context has an `exception` key (`ValueError('forced failure for the callback demo')`) and no `reason`. DAG-level context has `reason == "task_failure"` and no `exception` key.
- `context["ti"]` IS present in the DAG-level callback in 3.4.0 in both modes, and was the failed task (`boom`). The docs still advise not to rely on task-instance variables in DAG-level callbacks; this shows only that on this simple single-failure DAG it was populated.
- The key sets differ by mode: the in-process run also includes `ds`, `ds_nodash`, `ts`, `ts_nodash`, `ts_nodash_with_tz`, `logical_date`, `data_interval_start/end`, `prev_data_interval_*_success`; the real-scheduler callbacks do not. Tests therefore assert only a small common subset (`dag`, `dag_run`, `run_id`, `ti`, `task_instance`, `params`).
- The real-scheduler run needs `airflow dag-processor` for the DAG-level callback (DAG callbacks are executed there); the helper starts it only when `dag_processor=True`. Without it was NOT tested, so no claim is made about what happens.
- Notifiers: `from airflow.sdk import BaseNotifier` imports warning-free (the old `airflow.notifications.basenotifier` path raises `DeprecatedImportWarning`). `SlackNotifier` and `SmtpNotifier` also import warning-free in this image but were not run (no Slack/SMTP server). A custom `BaseNotifier` subclass works as a callback and its `message` template field was rendered (`ch10_notifier failed: boom`).

### ch11 notes

- Accuracy on the held-out 200 test rows is `0.815` (LogisticRegression, fixed seeds), identical on every run (`test_accuracy_is_deterministic`). Default threshold constant `0.80` -> `deploy`; `CH11_THRESHOLD=0.5` -> `deploy`; `CH11_THRESHOLD=1.01` -> `alert`. The unselected branch is `skipped`; the DagRun ends `success` in both cases (asserted).
- Train/test split: row indices are saved in `data.npz`; the test asserts the two index sets are disjoint and together cover all 1000 rows (800 + 200). The DAG itself also asserts disjointness before saving.
- XCom holds only paths (`prepare_data`, `train`, `deploy`, `alert` return a path string) and `{"accuracy": float, "model_path": str}` from `evaluate`; the test asserts each serialised value is under 500 characters. The gate is flat (no TaskGroup), so the branch returns the plain ids `deploy` / `alert`.
- Shared storage: tasks exchange files through `CH11_WORK_DIR` (a temp dir in the tests). This works because `dag.test()` runs everything in one process/container; with several workers the directory must be shared storage (not verified here).
- Only the in-process `dag.test()` mode was run for this DAG, not a real scheduler.

## Image sizes and smoke run

Image sizes captured 2026-11-30.

```console
$ docker images apache/airflow
IMAGE                  ID             DISK USAGE   CONTENT SIZE   EXTRA
apache/airflow:3.4.0   a8d9d19c563c        3.2GB          648MB        
$ docker images airflow-tutorial
IMAGE                    ID             DISK USAGE   CONTENT SIZE   EXTRA
airflow-tutorial:3.4.0   3cb786f1460b       3.22GB          651MB        
```

Smoke run captured 2026-11-29.

```console
$ bash tests/smoke.sh
...
49 passed in 251.25s (0:04:11)
EXIT 0
```

(The `EXIT 0` line is the exit code, appended by the wrapper that ran the script; the progress dots are elided.)
