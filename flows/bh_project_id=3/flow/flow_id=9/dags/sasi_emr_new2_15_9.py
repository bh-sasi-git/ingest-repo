
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='sasi_emr_new2_15_9', dag_params={})
lineage_task = LineageTask(dag_id='sasi_emr_new2_15_9', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='sasi_emr_new2_15_9',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['12346', 'dev'],
    params={
    "customer_root_base": "s3://bh-dev-utils",
    "pipelines_base_path": "s3://bh-dev-utils/pipelines",
    "runtime_params_base_path": "s3://bh-dev-utils/runtime_params",
    "bh_environment_name": "AWS Development",
    "bh_environment_id": 1001,
    "bh_kc_secret_url": "/bh/app/testk3s/aws/keycloak/1001/v1/secrets",
    "cloud_type": "aws",
    "cloud_provider": "AWS",
    "engine_version": "3.2.6",
    "driver_jars": "postgresql-42.7.12.jar"
}
) as dag:


    from airflow.operators.python import PythonOperator
    start_flow_task = PythonOperator(
        task_id='start_flow_task',
        python_callable=common_task.start_dag_task,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        params = {
            'flow_id': 9,
            'flow_name': 'sasi_emr_new2_15',
            'flow_key': 'sasi_emr_new2_15',
            'bh_project_id': 3,
            'project_name': 'NEW_PROJECT',
            'flow_tags': [{'key': 'drn', 'value': '12346'}, {'key': 'environment', 'value': 'dev'}],
            'flow_type': 'DATA_PIPELINE',
            'tenant_id': 1,
            'flow_status': 'In Progress',
        }
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.emr import acquire_emr_compute_pool

    _acquire_params = {
        "compute_config_id": 1,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": 15,
        "flow_id": 9,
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
            "name": "{{ dag.dag_id }}_run_jobs_input_15_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-dev-utils/pipelines/main.py",
            "main_python_file": "s3://bh-dev-utils/pipelines/main.py",
            "parameters": [
                "s3://bh-dev-utils/pipelines/bh_project_id=3/pipeline/pipeline_id=19/input_15.json",
                "aws",
                "s3://bh-dev-utils/schemas"
            ],
            "args": [
                "s3://bh-dev-utils/pipelines/bh_project_id=3/pipeline/pipeline_id=19/input_15.json",
                "aws",
                "s3://bh-dev-utils/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": 15,
        "flow_id": 9,
        "pipeline_id": 19,
        "pipeline_name": "input_15",
        "pipeline_key": "input_15",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": True,
        "compute_xcom_key": "return_value",
        "facts_source": "emr"
    }
    run_jobs_input_15 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_jobs_input_15',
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
            "name": "{{ dag.dag_id }}_run_jobs_silver_raw_input_to_output_load_261211_fa5e_{{ ts_nodash }}",
            "job_type": "pyspark",
            "python_file": "s3://bh-dev-utils/pipelines/main.py",
            "main_python_file": "s3://bh-dev-utils/pipelines/main.py",
            "parameters": [
                "s3://bh-dev-utils/pipelines/bh_project_id=3/pipeline/pipeline_id=20/silver_raw_input_to_output_load_261211_fa5e.json",
                "aws",
                "s3://bh-dev-utils/schemas"
            ],
            "args": [
                "s3://bh-dev-utils/pipelines/bh_project_id=3/pipeline/pipeline_id=20/silver_raw_input_to_output_load_261211_fa5e.json",
                "aws",
                "s3://bh-dev-utils/schemas"
            ],
            "action_on_failure": "CONTINUE"
        },
        "pool_enabled": True,
        "airflow_connection_id": "aws_default",
        "ingestion_group_id": 15,
        "flow_id": 9,
        "pipeline_id": 20,
        "pipeline_name": "silver_raw_input_to_output_load_261211_fa5e",
        "pipeline_key": "silver_raw_input_to_output_load_261211_fa5e",
        "pool_heartbeat_interval_seconds": 120,
        "pool_release_lease": True,
        "compute_xcom_key": "return_value",
        "facts_source": "emr"
    }
    run_jobs_silver_raw_input_to_output_load_261211_fa5e = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_jobs_silver_raw_input_to_output_load_261211_fa5e',
        python_callable=submit_job_to_emr_cluster,
        params=_submit_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.providers.amazon.aws.operators.emr import EmrTerminateJobFlowOperator    
    delete_compute = EmrTerminateJobFlowOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='delete_compute',
        job_flow_id="None",
        aws_conn_id='None',
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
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
    create_compute >> run_jobs_input_15
    run_jobs_input_15 >> run_jobs_silver_raw_input_to_output_load_261211_fa5e
    create_compute >> run_jobs_silver_raw_input_to_output_load_261211_fa5e
    run_jobs_silver_raw_input_to_output_load_261211_fa5e >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task
