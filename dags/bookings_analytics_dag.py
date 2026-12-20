from datetime import datetime
import csv
import os
from airflow.operators.python import PythonOperator
from airflow import DAG
from airflow.operators.bash import BashOperator


# файлы, в которые записываются результаты задач
result_files = {
    1: [
        "query_1_monthly.csv",
        "query_1_min_months.csv",
        "query_1_max_months.csv",
        "query_1_room_types.csv",
    ],
    2: ["query_2_canceled_percent_2025.csv"],
    3: ["query_3_monthly_avg.csv", "query_3_segments.csv"],
    4: ["query_4_monthly.csv", "query_4_pivot.csv"],
    5: ["query_5_stats.csv", "query_5_top_bookings.csv"],
    6: [
        "query_6_date_bounds.csv",
        "query_6_calendar.csv",
        "query_6_stats.csv",
        "query_6_busiest_days.csv",
        "query_6_voidest_days.csv",
    ],
}


def check_results(query_number, filenames):
    for filename in filenames:
        path = f"/opt/airflow/data/results/{filename}"

        # проверка на существование
        if not os.path.isfile(path):
            raise ValueError(f"В запросе {query_number} отсутствует файл {filename}")

        with open(path, "r", encoding="utf-8", newline="") as file:
            reader = csv.reader(file)
            # пропустим заголовок
            next(reader, None)
            # проверка на существование хотя бы одной не пустой строчки
            has_data = any(any(cell.strip() for cell in row) for row in reader)
        if not has_data:
            raise ValueError(f"В запросе {query_number} нет данных в файле {filename}")

        print(f"В запросе {query_number} по файлу {filename} есть данные")


def finish_dag(dag_run):
    problems = []
    for task_instance in dag_run.get_task_instances():
        # задачу проверки всего дага не проверяем
        if task_instance.task_id == "finish":
            continue

        # задача закончилась неуспешно
        if task_instance.state != "success":
            problems.append(
                f"{task_instance.task_id}: {task_instance.state}"
            )

    if problems:
        raise ValueError("DAG завершился неуспешно, ошибки: "+ ", ".join(problems))

    print("DAG выполнен успешно.")


with DAG(
    dag_id="bookings_analytics",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=6,
) as dag:

    # задаем задачу подготовки данных
    prepare_data = BashOperator(
        task_id="prepare_data",
        bash_command="python /opt/airflow/scripts/prepare_data.py"
    )

    # задача проверки состояний всех задач
    finish = PythonOperator(
        task_id="finish",
        python_callable=finish_dag,
        trigger_rule="all_done"
    )

    # задаем задачу для запроса и проверки каждого запроса
    for number in range(1, 7):
        query = BashOperator(
            task_id=f"query_{number}",
            bash_command=f"python /opt/airflow/scripts/query_{number}.py"
        )

        check = PythonOperator(
            task_id=f"check_query_{number}",
            python_callable=check_results,
            op_kwargs={
                "query_number": number,
                "filenames": result_files[number]
            }
        )

        # порядок выполнения: каждый запрос не может начаться без подготовки данных, и каждая проверка - без выполнения запроса
        prepare_data >> query >> check >> finish