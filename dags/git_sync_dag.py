from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import logging

# Define the Python function to execute
def write_to_logs():
    # 1. Standard print statements are captured by Airflow
    print("TEST LOG: This is a standard Python print statement.")
    
    # 2. You can also use the official Airflow task logger
    logger = logging.getLogger("airflow.task")
    logger.info("TEST LOG: This is an info log from the Airflow logger.")
    logger.warning("TEST LOG: This is a warning log just to show colors!")
    
    return "Python task completed successfully."

# Define the DAG
with DAG(
    dag_id="simple_console_log_test",
    start_date=datetime(2024, 1, 1),
    schedule=None,  # <-- UPDATED FOR AIRFLOW 3.x
    catchup=False,
    tags=["testing"],
) as dag:

    # Task 1: Print a message using bash
    bash_task = BashOperator(
        task_id="log_via_bash",
        bash_command='echo "TEST LOG: Hello from the Bash Operator!"'
    )

    # Task 2: Print a message using Python
    python_task = PythonOperator(
        task_id="log_via_python",
        python_callable=write_to_logs
    )

    # Set the execution order (Bash runs first, then Python)
    bash_task >> python_task