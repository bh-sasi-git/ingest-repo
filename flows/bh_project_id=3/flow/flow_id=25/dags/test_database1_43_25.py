
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='test_database1_43_25', dag_params={})
lineage_task = LineageTask(dag_id='test_database1_43_25', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='test_database1_43_25',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['dev'],
    params={
    "customer_root_base": "s3://bh-nprd-client-glue-378084046352-us-east-1-an",
    "pipelines_base_path": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines",
    "runtime_params_base_path": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/runtime_params",
    "engine_version": "3.4.1",
    "driver_jars": "postgresql-42.7.12.jar,iceberg-spark-runtime-3.5_2.12-1.11.0.jar,iceberg-aws-bundle-1.11.0.jar,iceberg-aws-1.11.0.jar,hadoop-aws-3.4.3.jar,spark-excel_2.12-3.5.1_0.20.4.jar",
    "bh_environment_name": "AWS Development",
    "bh_environment_id": 1001,
    "bh_kc_secret_url": "/bh/app/testk3s/aws/keycloak/1001/v3/secrets",
    "region": "us-east-1",
    "aws_region": "us-east-1",
    "cloud_type": "aws",
    "cloud_provider": "aws"
}
) as dag:


    from airflow.operators.python import PythonOperator
    start_flow_task = PythonOperator(
        task_id='start_flow_task',
        python_callable=common_task.start_dag_task,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        params = {
            'flow_id': 25,
            'flow_name': 'test_database1_43',
            'flow_key': 'test_database1_43',
            'bh_project_id': 3,
            'project_name': 'NEW_PROJECT',
            'flow_tags': [{'key': 'environment', 'value': 'dev'}],
            'flow_type': 'INGESTION',
            'tenant_id': 1,
            'flow_status': 'In Progress',
        }
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.feed_control.db_ingest.prepare_task import (
        prepare_db_ingest,
    )

    _prepare_params = {
        "feed_name": "test_database1",
        "input_key": "public.shipmnts",
        "watermark_enabled": False,
        "watermark_name": "incremental",
        "watermark_type": "TIMESTAMP",
        "timestamp_column": "<<timestamp_column>>",
        "incremental_operator": ">",
        "lookback_interval": "",
        "watermark_ts_column": "load_ts",
        "feed_key_column": "feed_name",
        "watermark_None_sentinel": "1901-01-01 00:00:00",
        "control_catalog": "main",
        "control_schema": "control",
        "feed_id": "test_database1"
    }
    prepare_db_ingest = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='prepare_db_ingest',
        python_callable=prepare_db_ingest,
        params=_prepare_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import acquire_emr_compute_pool

    _acquire_params = {
        "compute_config_id": 1,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 25,
        "pool_namespace": "default"
    }
    create_compute = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='create_compute',
        python_callable=acquire_emr_compute_pool,
        params=_acquire_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import submit_job_to_emr_cluster
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_pipelines_shipmnts_43_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/main.py",
            "main_python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/main.py",
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=58/shipmnts_43.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "args": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=58/shipmnts_43.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 25,
        "pipeline_id": 58,
        "pipeline_name": "shipmnts_43",
        "pipeline_key": "shipmnts_43",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": False,
        "compute_xcom_key": "return_value",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='prepare_db_ingest', key='batch_id') }}",
        "batch_control": "{{ ti.xcom_pull(task_ids='prepare_db_ingest', key='batch_control') }}",
        "validate_inbound_task_id": "prepare_db_ingest",
        "feed_name": "test_database1",
        "facts_source": "emr"
    }
    run_pipelines_shipmnts_43 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_shipmnts_43',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import submit_job_to_emr_cluster
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/main.py",
            "main_python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/main.py",
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=59/silver_raw_shipmnts_to_shipments_load_261217_10b8.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "args": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=59/silver_raw_shipmnts_to_shipments_load_261217_10b8.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 25,
        "pipeline_id": 59,
        "pipeline_name": "silver_raw_shipmnts_to_shipments_load_261217_10b8",
        "pipeline_key": "silver_raw_shipmnts_to_shipments_load_261217_10b8",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": True,
        "compute_xcom_key": "return_value",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='prepare_db_ingest', key='batch_id') }}",
        "batch_control": "{{ ti.xcom_pull(task_ids='prepare_db_ingest', key='batch_control') }}",
        "validate_inbound_task_id": "prepare_db_ingest",
        "feed_name": "test_database1",
        "facts_source": "emr"
    }
    run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.feed_control.db_ingest.finalize_task import (
        finalize_db_ingest,
    )

    _finalize_params = {
        "feed_name": "test_database1",
        "input_key": "public.shipmnts",
        "watermark_enabled": False,
        "watermark_name": "incremental",
        "watermark_type": "TIMESTAMP",
        "watermark_ts_column": "load_ts",
        "feed_key_column": "feed_name",
        "control_catalog": "main",
        "control_schema": "control",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='prepare_db_ingest', key='batch_id') }}",
        "new_watermark_ts": "<<new_watermark_ts>>"
    }
    finalize_db_ingest = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='finalize_db_ingest',
        python_callable=finalize_db_ingest,
        params=_finalize_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import safety_release_emr_compute_pool

    _release_params = {
        "compute_task_id": "create_compute",
        "ingestion_group_id": None,
        "flow_id": 25
    }
    delete_compute = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='delete_compute',
        python_callable=safety_release_emr_compute_pool,
        params=_release_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        trigger_rule='all_done',
    )


    from airflow.operators.python import PythonOperator
    end_flow_task = PythonOperator(
        task_id='end_flow_task',
        pre_execute=common_task.pre_execute_callback,
        python_callable=common_task.end_dag_task,
        on_success_callback=common_task.flow_success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    start_flow_task >> prepare_db_ingest
    prepare_db_ingest >> create_compute
    create_compute >> run_pipelines_shipmnts_43
    run_pipelines_shipmnts_43 >> run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8
    create_compute >> run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8
    run_pipelines_silver_raw_shipmnts_to_shipments_load_261217_10b8 >> finalize_db_ingest
    finalize_db_ingest >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task
