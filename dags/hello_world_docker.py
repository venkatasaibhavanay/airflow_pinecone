from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator


with DAG(
    dag_id="hello_world_docker",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["docker"],
) as dag:

    print_hello = DockerOperator(
        task_id="print_hello",
        image="hello-image",
        api_version="auto",
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
    )

    print_goodbye = DockerOperator(
        task_id="print_goodbye",
        image="goodbye-image",
        api_version="auto",
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
    )

    print_hello >> print_goodbye