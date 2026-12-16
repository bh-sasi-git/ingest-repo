
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='csv_ingestion333_79_210', dag_params={})
lineage_task = LineageTask(dag_id='csv_ingestion333_79_210', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='csv_ingestion333_79_210',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['12346', 'dev'],
    params={
    "customer_root_base": "s3://bh-nprd-client-glue-378084046352-us-east-1-an",
    "pipelines_base_path": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines",
    "runtime_params_base_path": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/runtime_params",
    "engine_version": "3.4.1",
    "driver_jars": "postgresql-42.7.12.jar,iceberg-aws-bundle-1.11.0.jar,iceberg-aws-1.11.0.jar,hadoop-aws-3.4.3.jar,iceberg-spark-runtime-3.5_2.12-1.11.0.jar",
    "bh_environment_name": "Latestpodrole",
    "bh_environment_id": 27,
    "bh_kc_secret_url": "/bh/app/local18/aws/keycloak/27/v1/secrets",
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
            'flow_id': 210,
            'flow_name': 'csv_ingestion333_79',
            'flow_key': 'csv_ingestion333_79',
            'bh_project_id': 19,
            'project_name': 'NEW_PROJEcT_aws',
            'flow_tags': [{'key': 'drn', 'value': '12346'}, {'key': 'environment', 'value': 'dev'}],
            'flow_type': 'INGESTION',
            'tenant_id': 12,
            'flow_status': 'In Progress',
        }
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import acquire_emr_compute_pool

    _acquire_params = {
        "compute_config_id": 21,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 210,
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

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_jobs_csv_ingestion333_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "main_python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=144/csv_ingestion333.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "args": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=144/csv_ingestion333.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 210,
        "pipeline_id": 144,
        "pipeline_name": "csv_ingestion333",
        "pipeline_key": "csv_ingestion333",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": False,
        "compute_xcom_key": "return_value",
        "facts_source": "emr"
    }
    run_jobs_csv_ingestion333 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_jobs_csv_ingestion333',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import submit_job_to_emr_cluster

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_jobs_input_f0enf_4wt0a_79_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "main_python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=142/input_f0enf_4wt0a_79.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "args": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=142/input_f0enf_4wt0a_79.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 210,
        "pipeline_id": 142,
        "pipeline_name": "input_f0enf_4wt0a_79",
        "pipeline_key": "input_f0enf_4wt0a_79",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": False,
        "compute_xcom_key": "return_value",
        "facts_source": "emr"
    }
    run_jobs_input_f0enf_4wt0a_79 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_jobs_input_f0enf_4wt0a_79',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import submit_job_to_emr_cluster

    _submit_params = {
        "compute_task_id": "create_compute",
        "step_config": {
            "name": "{{ dag.dag_id }}_run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "main_python_file": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/scripts/main.py",
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=143/silver_raw_input_f0enf_4wt0a_to_261216_12b3.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "args": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=19/pipeline/pipeline_id=143/silver_raw_input_f0enf_4wt0a_to_261216_12b3.json",
                "aws",
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": None,
        "flow_id": 210,
        "pipeline_id": 143,
        "pipeline_name": "silver_raw_input_f0enf_4wt0a_to_261216_12b3",
        "pipeline_key": "silver_raw_input_f0enf_4wt0a_to_261216_12b3",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": True,
        "compute_xcom_key": "return_value",
        "facts_source": "emr"
    }
    run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import safety_release_emr_compute_pool

    _release_params = {
        "compute_task_id": "create_compute",
        "ingestion_group_id": None,
        "flow_id": 210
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

    start_flow_task >> create_compute
    create_compute >> run_jobs_csv_ingestion333
    run_jobs_csv_ingestion333 >> run_jobs_input_f0enf_4wt0a_79
    create_compute >> run_jobs_input_f0enf_4wt0a_79
    run_jobs_input_f0enf_4wt0a_79 >> run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3
    create_compute >> run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3
    run_jobs_silver_raw_input_f0enf_4wt0a_to_261216_12b3 >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task
