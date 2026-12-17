
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='ingestion_k3s_40_23', dag_params={})
lineage_task = LineageTask(dag_id='ingestion_k3s_40_23', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='ingestion_k3s_40_23',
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
            'flow_id': 23,
            'flow_name': 'ingestion_k3s_40',
            'flow_key': 'ingestion_k3s_40',
            'bh_project_id': 3,
            'project_name': 'NEW_PROJECT',
            'flow_tags': [{'key': 'environment', 'value': 'dev'}],
            'flow_type': 'INGESTION',
            'tenant_id': 1,
            'flow_status': 'In Progress',
        }
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.feed_control.sla.inbound.validate_task import (
        validate_inbound_files,
    )
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _validate_params = {
        "bucket_name": "bh-k3s-poc-staging-378084046352",
        "source_prefix": "file_ingestion",
        "cloud_type": "aws",
        "airflow_connection_id": "aws_default",
        "secret_name": "bh-s3-awss3",
        "filename_regex": None,
        "min_bytes": 1,
        "max_bytes": None,
        "min_files": 1,
        "max_files": None,
        "quarantine_prefix": "file_ingestion/rejected",
        "fail_on_invalid": True,
        "use_valid_files_manifest": False,
        "runtime_params_base_path": "s3://bh-nprd-client-glue-378084046352-us-east-1-an/runtime_params",
        "sources": [
            {
                "source_name": "example",
                "prefix": "file_ingestion",
                "filename_regex": "^example[.]xlsx$",
                "ignore_subfolders": True,
                "is_required": True,
                "min_bytes": 10,
                "min_files": 1
            },
            {
                "source_name": "input_8b54o",
                "prefix": "file_ingestion",
                "filename_regex": "^input[.]csv$",
                "ignore_subfolders": True,
                "is_required": True,
                "min_bytes": 10,
                "min_files": 1
            },
            {
                "source_name": "input_o8m8a",
                "prefix": "file_ingestion",
                "filename_regex": "^input[.]csv$",
                "ignore_subfolders": True,
                "is_required": True,
                "min_bytes": 10,
                "min_files": 1
            }
        ],
        "allow_control_table_failure": False,
        "require_batch_id": None,
        "require_feed_control_policy": True,
        "control_catalog": "main",
        "control_schema": "control",
        "feed_name": "ingestion_k3s",
        "feed_id": "ingestion_k3s"
    }
    validate_inbound_files = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='validate_inbound_files',
        python_callable=validate_inbound_files,
        params=_validate_params,
        on_success_callback=feed_control_callbacks.validate_inbound_success_callback,
        on_failure_callback=feed_control_callbacks.validate_inbound_failure_callback,
    )


    from airflow.operators.empty import EmptyOperator

    create_compute = EmptyOperator(
        task_id='create_compute',
        # Kubernetes managed compute: no cluster create in the DAG
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.kubernetes import submit_job_to_kubernetes
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "job_config": {
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=53/ingestion_k3s.json",
                "aws",
                "/app/tmp/schemas/"
            ]
        },
        "compute_config_id": 2,
        "engine_type": "pyspark",
        "namespace": "spark-operator",
        "airflow_connection_id": "kubernetes_default",
        "kubernetes_conn_id": "kubernetes_default",
        "ingestion_group_id": None,
        "flow_id": 23,
        "pipeline_id": 53,
        "pipeline_name": "ingestion_k3s",
        "pipeline_key": "ingestion_k3s",
        "bh_project_id": 3,
        "bh_env_id": 1001,
        "delete_on_termination": True,
        "facts_source": "databricks",
        "cloud_provider": "aws",
        "aws_region": "us-east-1",
        "valid_files": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='valid_files') }}",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='batch_id') }}",
        "batch_control": "{{ ti.xcom_pull(task_ids='validate_inbound_files', key='batch_control') }}",
        "validate_inbound_task_id": "validate_inbound_files",
        "feed_name": "ingestion_k3s"
    }
    run_pipelines_ingestion_k3s = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_ingestion_k3s',
        python_callable=submit_job_to_kubernetes,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.kubernetes import submit_job_to_kubernetes
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "job_config": {
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=51/input_8b54o_40.json",
                "aws",
                "/app/tmp/schemas/"
            ]
        },
        "compute_config_id": 2,
        "engine_type": "pyspark",
        "namespace": "spark-operator",
        "airflow_connection_id": "kubernetes_default",
        "kubernetes_conn_id": "kubernetes_default",
        "ingestion_group_id": None,
        "flow_id": 23,
        "pipeline_id": 51,
        "pipeline_name": "input_8b54o_40",
        "pipeline_key": "input_8b54o_40",
        "bh_project_id": 3,
        "bh_env_id": 1001,
        "delete_on_termination": True,
        "facts_source": "databricks",
        "cloud_provider": "aws",
        "aws_region": "us-east-1",
        "valid_files": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='valid_files') }}",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='batch_id') }}",
        "batch_control": "{{ ti.xcom_pull(task_ids='validate_inbound_files', key='batch_control') }}",
        "validate_inbound_task_id": "validate_inbound_files",
        "feed_name": "ingestion_k3s"
    }
    run_pipelines_input_8b54o_40 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_input_8b54o_40',
        python_callable=submit_job_to_kubernetes,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.kubernetes import submit_job_to_kubernetes
    import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

    _submit_params = {
        "job_config": {
            "parameters": [
                "s3://bh-nprd-client-glue-378084046352-us-east-1-an/pipelines/bh_project_id=3/pipeline/pipeline_id=52/silver_raw_input_8b54o_to_output_261217_64cd.json",
                "aws",
                "/app/tmp/schemas/"
            ]
        },
        "compute_config_id": 2,
        "engine_type": "pyspark",
        "namespace": "spark-operator",
        "airflow_connection_id": "kubernetes_default",
        "kubernetes_conn_id": "kubernetes_default",
        "ingestion_group_id": None,
        "flow_id": 23,
        "pipeline_id": 52,
        "pipeline_name": "silver_raw_input_8b54o_to_output_261217_64cd",
        "pipeline_key": "silver_raw_input_8b54o_to_output_261217_64cd",
        "bh_project_id": 3,
        "bh_env_id": 1001,
        "delete_on_termination": True,
        "facts_source": "databricks",
        "cloud_provider": "aws",
        "aws_region": "us-east-1",
        "valid_files": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='valid_files') }}",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='batch_id') }}",
        "batch_control": "{{ ti.xcom_pull(task_ids='validate_inbound_files', key='batch_control') }}",
        "validate_inbound_task_id": "validate_inbound_files",
        "feed_name": "ingestion_k3s"
    }
    run_pipelines_silver_raw_input_8b54o_to_output_261217_64cd = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_silver_raw_input_8b54o_to_output_261217_64cd',
        python_callable=submit_job_to_kubernetes,
        params=_submit_params,
        on_success_callback=feed_control_callbacks.submit_job_success_callback,
        on_failure_callback=feed_control_callbacks.submit_job_failure_callback,
    )


    from airflow.operators.python import PythonOperator
    import os
    from airflow.hooks.base import BaseHook
    from cloud_factory import CloudFactory

    def archive_processed_files(**context):
        params = context.get("params") or {}
        bucket_name = params.get("bucket_name")
        archive_prefix = params.get("archive_prefix")
        cloud_type = (params.get("cloud_type") or "aws").lower()
        if not bucket_name:
            raise ValueError("bucket_name is required for ArchiveProcessedFiles")
        if not archive_prefix:
            raise ValueError("archive_prefix is required for ArchiveProcessedFiles")
        if cloud_type not in ["aws", "gcp", "azure", "databricks"]:
            raise ValueError(f"Unsupported cloud_type '{cloud_type}' for ArchiveProcessedFiles")

        input_files = params.get("files")
        if isinstance(input_files, str) and "{" in input_files:
            input_files = context["task"].render_template(input_files, context)
            if isinstance(input_files, str):
                import ast
                try:
                    input_files = ast.literal_eval(input_files)
                except (ValueError, SyntaxError):
                    logger.warning("Rendered input_files is not valid Python literal", extra={"rendered_input_files": input_files})
                    input_files = None
        if input_files is None:
            input_files = []
        elif not isinstance(input_files, list):
            input_files = [input_files] if input_files else []
        source_prefix = (params.get("source_prefix") or "").lstrip("/")
        airflow_connection_id = params.get("airflow_connection_id", "aws_default")
        delete_source = params.get("delete_source", True)
        allow_empty = params.get("allow_empty", True)

        factory_kwargs = {}
        if cloud_type == "aws":
            from airflow_plugins.compute_pool.emr import _resolve_aws_credentials
            factory_kwargs.update(_resolve_aws_credentials(airflow_connection_id))
        elif cloud_type == "gcp":
            from airflow_plugins.compute_pool.gcp_credentials import (
                DEFAULT_GCP_CONN_ID,
                _resolve_gcp_credentials,
            )
            factory_kwargs.update(
                _resolve_gcp_credentials(airflow_connection_id or DEFAULT_GCP_CONN_ID)
            )
        elif cloud_type == "azure":
            from airflow_plugins.compute_pool.azure_credentials import (
                DEFAULT_AZURE_CONN_ID,
                _resolve_azure_storage_credentials,
            )
            factory_kwargs.update(
                _resolve_azure_storage_credentials(
                    airflow_connection_id or DEFAULT_AZURE_CONN_ID
                )
            )
            if not factory_kwargs.get("connection_string") and not factory_kwargs.get("account_url"):
                raise ValueError(
                    "Azure storage requires Airflow connection credentials or ambient "
                    "AZURE_STORAGE_CONNECTION_STRING / AZURE_STORAGE_ACCOUNT_URL"
                )
        elif cloud_type == "databricks":
            import os as _os
            extras = {}
            workspace_url = ""
            token = ""
            try:
                conn = BaseHook.get_connection(airflow_connection_id)
                workspace_url = (conn.host or "").rstrip("/")
                token = conn.password or ""
                extras = conn.extra_dejson or {}
            except Exception:
                pass
            if not workspace_url or not token:
                workspace_url = (
                    (_os.environ.get("DATABRICKS_HOST") or _os.environ.get("DATABRICKS_SERVER_HOSTNAME") or "")
                    .strip()
                    .rstrip("/")
                )
                if workspace_url and not workspace_url.startswith("http"):
                    workspace_url = f"https://{workspace_url}"
                token = (_os.environ.get("DATABRICKS_TOKEN") or "").strip()
            if not workspace_url or not token:
                raise ValueError(
                    "Databricks connection must have host and password (token), "
                    "or set DATABRICKS_HOST/DATABRICKS_TOKEN for ArchiveProcessedFiles"
                )
            factory_kwargs["databricks_workspace_url"] = workspace_url
            factory_kwargs["databricks_token"] = token
            storage_backend = extras.get("storage_backend")
            if storage_backend:
                factory_kwargs["storage_backend"] = storage_backend
            account_url = extras.get("account_url")
            if account_url:
                factory_kwargs["account_url"] = account_url

            storage_secret_name = (
                params.get("secret_name")
                or extras.get("secret_name")
            )
            if storage_secret_name:
                factory_kwargs["storage_secret_name"] = storage_secret_name
                factory_kwargs["storage_backend"] = "azure_blob"

            secrets_scope_name = extras.get("secrets_scope_name")
            if secrets_scope_name:
                factory_kwargs["secrets_scope_name"] = secrets_scope_name

            secrets_backend_type = extras.get("secrets_backend_type") or "databricks"
            if secrets_backend_type:
                factory_kwargs["secrets_backend_type"] = secrets_backend_type
        else:
            raise ValueError(f"Unsupported cloud_type '{cloud_type}' for ArchiveProcessedFiles storage")

        factory = CloudFactory(cloud_type, **factory_kwargs)
        storage = factory.get_storage(cloud_type)
        ti = context["ti"]
        ds_nodash = context.get("ds_nodash") or "unknown_date"

        def _is_truthy_folder_flag(value):
            return str(value).strip().lower() in {"true", "1", "yes"}

        def _is_directory_like_object(obj):
            key = str((obj or {}).get("key") or "")
            if not key or key.endswith("/"):
                return True
            metadata = (obj or {}).get("metadata") or {}
            if isinstance(metadata, dict) and _is_truthy_folder_flag(metadata.get("hdi_isfolder")):
                return True
            return False

        def _extract_source_key(item):
            if isinstance(item, str):
                return item
            if isinstance(item, dict):
                return (
                    item.get("key")
                    or item.get("source_key")
                    or item.get("object_key")
                    or item.get("path")
                )
            return None

        files_to_archive = []
        if isinstance(input_files, list):
            for item in input_files:
                source_key = _extract_source_key(item)
                if source_key:
                    files_to_archive.append(source_key)

        # Multi-sheet Excel files yield one input entry per sheet, all
        # pointing at the same source key — dedupe or delete_source
        # would fail archiving the same file twice.
        files_to_archive = list(dict.fromkeys(files_to_archive))
        files_were_provided = "files" in params

        if not files_to_archive and (files_were_provided or not source_prefix):
            if not allow_empty:
                from bh_errors import BhErrors, BhKnownError
                raise BhKnownError(
                    code=BhErrors.BH_ARC_001,
                    reason="NO_FILES_TO_ARCHIVE",
                    message="No files to archive",
                    details={
                        "bucket_name": bucket_name,
                        "archive_prefix": archive_prefix,
                    },
                )
            summary = {
                "cloud_type": cloud_type,
                "bucket_name": bucket_name,
                "archive_prefix": archive_prefix,
                "archived_count": 0,
                "delete_source": delete_source,
                "archived_files": [],
            }
            ti.xcom_push(key="archived_files", value=[])
            ti.xcom_push(key="archive_summary", value=summary)
            return summary

        if not files_to_archive:
            objects_with_metadata = []
            if hasattr(storage, "list_objects_with_metadata"):
                objects_with_metadata = storage.list_objects_with_metadata(
                    bucket_name=bucket_name,
                    prefix=source_prefix,
                ) or []

            if objects_with_metadata:
                files_to_archive = [
                    str(obj.get("key"))
                    for obj in objects_with_metadata
                    if not _is_directory_like_object(obj)
                ]
            else:
                files_to_archive = storage.list_objects(bucket_name=bucket_name, prefix=source_prefix) or []
                files_to_archive = [k for k in files_to_archive if k and not k.endswith("/")]

        if not files_to_archive and not allow_empty:
            from bh_errors import BhErrors, BhKnownError
            raise BhKnownError(
                code=BhErrors.BH_ARC_001,
                reason="NO_FILES_TO_ARCHIVE",
                message="No files to archive",
                details={
                    "bucket_name": bucket_name,
                    "archive_prefix": archive_prefix,
                    "source_prefix": source_prefix,
                },
            )

        archived_files = []
        for source_key in files_to_archive:
            base_name = os.path.basename(source_key)
            dest_key = f"{archive_prefix.strip('/')}/{ds_nodash}/{base_name}"
            if delete_source:
                moved = storage.move_object(
                    source_bucket_name=bucket_name,
                    source_object_key=source_key,
                    destination_bucket_name=bucket_name,
                    destination_object_key=dest_key,
                )
                if not moved:
                    raise RuntimeError(
                        f"Failed to move '{source_key}' to '{dest_key}' for cloud_type '{cloud_type}'"
                    )
            else:
                copied = storage.copy_object(
                    source_bucket_name=bucket_name,
                    source_object_key=source_key,
                    destination_bucket_name=bucket_name,
                    destination_object_key=dest_key,
                )
                if not copied:
                    raise RuntimeError(
                        f"Failed to copy '{source_key}' to '{dest_key}' for cloud_type '{cloud_type}'"
                    )
            archived_files.append({"source_key": source_key, "archive_key": dest_key})

        summary = {
            "cloud_type": cloud_type,
            "bucket_name": bucket_name,
            "archive_prefix": archive_prefix,
            "archived_count": len(archived_files),
            "delete_source": delete_source,
            "archived_files": archived_files,
        }
        ti.xcom_push(key="archived_files", value=archived_files)
        ti.xcom_push(key="archive_summary", value=summary)
        return summary

    _archive_params = {
        "bucket_name": "bh-k3s-poc-staging-378084046352",
        "source_prefix": "",
        "archive_prefix": "Archive/file_ingestion",
        "cloud_type": "aws",
        "airflow_connection_id": "aws_default",
        "secret_name": "bh-s3-awss3",
        "delete_source": True,
        "allow_empty": True,
        "files": "{{ task_instance.xcom_pull(task_ids='validate_inbound_files', key='valid_files') }}"
    }
    archive_processed_files = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='archive_processed_files',
        python_callable=archive_processed_files,
        params=_archive_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.empty import EmptyOperator

    delete_compute = EmptyOperator(
        task_id='delete_compute',
        # Kubernetes managed compute: no cluster delete in the DAG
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

    start_flow_task >> validate_inbound_files
    validate_inbound_files >> create_compute
    create_compute >> run_pipelines_ingestion_k3s
    run_pipelines_ingestion_k3s >> run_pipelines_input_8b54o_40
    create_compute >> run_pipelines_input_8b54o_40
    run_pipelines_input_8b54o_40 >> run_pipelines_silver_raw_input_8b54o_to_output_261217_64cd
    create_compute >> run_pipelines_silver_raw_input_8b54o_to_output_261217_64cd
    run_pipelines_silver_raw_input_8b54o_to_output_261217_64cd >> archive_processed_files
    archive_processed_files >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task
