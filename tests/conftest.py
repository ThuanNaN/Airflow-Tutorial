import warnings

import pytest


@pytest.fixture(autouse=True)
def _deprecations_are_errors():
    """Turn Airflow deprecation shims into errors so DAGs cannot rely on them.

    Airflow's own warning classes (RemovedInAirflow4Warning,
    AirflowProviderDeprecationWarning) subclass DeprecationWarning, but the
    `airflow.decorators` -> `airflow.sdk` import shim emits a plain
    UserWarning saying "... is deprecated", so match that text as well.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        warnings.filterwarnings("error", message=r".*deprecated.*", category=UserWarning)
        yield
