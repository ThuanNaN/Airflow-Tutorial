FROM apache/airflow:3.4.0
RUN pip install --no-cache-dir pytest==9.2.0 scikit-learn==1.9.1 pandas==3.1.0 joblib==1.6.0 numpy==2.5.4
