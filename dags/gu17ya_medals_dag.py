import random
import time
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# Шляхи імпорту відрізняються в Airflow 2.x і 3.x — підтримуємо обидва варіанти
try:
    from airflow.sdk import DAG, TriggerRule                      # Airflow 3.x
except ImportError:
    from airflow import DAG                                       # Airflow 2.x
    from airflow.utils.trigger_rule import TriggerRule

try:
    from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator, BranchPythonOperator

try:
    from airflow.providers.common.sql.sensors.sql import SqlSensor
except ImportError:
    from airflow.sensors.sql import SqlSensor


# ---------------- Налаштування ----------------

# Ідентифікатор підключення до MySQL в Airflow (Admin → Connections)
MYSQL_CONN_ID = "goit_mysql_db"

# Власна схема й таблиця для результатів (щоб не перетинатися з іншими студентами)
MY_SCHEMA = "gu17ya"
RESULTS_TABLE = f"{MY_SCHEMA}.hw_dag_results"

# Таблиця з даними олімпіади
SOURCE_TABLE = "olympic_dataset.athlete_event_results"

MEDALS = ["Bronze", "Silver", "Gold"]

# Затримка за замовчуванням (с). Для демонстрації "failed" сенсора
# запустіть DAG з параметром {"delay_seconds": 35} (Trigger DAG w/ config).
DEFAULT_DELAY_SECONDS = 5


# ---------------- Python-функції ----------------

def pick_medal():
    """2. Випадково обирає один із трьох типів медалей."""
    medal = random.choice(MEDALS)
    print(f"Обрано медаль: {medal}")
    return medal  # значення потрапляє в XCom


def pick_medal_task(ti):
    """3. Розгалуження: повертає task_id завдання, яке треба виконати."""
    medal = ti.xcom_pull(task_ids="pick_medal")
    print(f"Запускаємо завдання calc_{medal}")
    return f"calc_{medal}"


def generate_delay(params):
    """5. Затримка перед перевіркою сенсором."""
    delay = int(params.get("delay_seconds", DEFAULT_DELAY_SECONDS))
    print(f"Затримка {delay} с...")
    time.sleep(delay)


def count_medals_sql(medal):
    """SQL для підрахунку записів з певною медаллю та запису результату в таблицю."""
    return f"""
        INSERT INTO {RESULTS_TABLE} (medal_type, count, created_at)
        SELECT '{medal}', COUNT(*), NOW()
        FROM {SOURCE_TABLE}
        WHERE medal = '{medal}';
    """


# ---------------- DAG ----------------

with DAG(
    dag_id="gu17ya_medals_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,            # запуск вручну
    catchup=False,
    params={"delay_seconds": DEFAULT_DELAY_SECONDS},
    tags=["gu17ya", "hw7"],
) as dag:

    # 1. Створення схеми та таблиці (IF NOT EXISTS)
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=MYSQL_CONN_ID,
        sql=[
            f"CREATE DATABASE IF NOT EXISTS {MY_SCHEMA};",
            f"""
            CREATE TABLE IF NOT EXISTS {RESULTS_TABLE} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10),
                count INT,
                created_at DATETIME
            );
            """,
        ],
    )

    # 2. Випадковий вибір медалі
    pick_medal_op = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal,
    )

    # 3. Розгалуження залежно від обраної медалі
    pick_medal_task_op = BranchPythonOperator(
        task_id="pick_medal_task",
        python_callable=pick_medal_task,
    )

    # 4. Три завдання підрахунку — виконається лише одне, інші будуть skipped
    calc_tasks = [
        SQLExecuteQueryOperator(
            task_id=f"calc_{medal}",
            conn_id=MYSQL_CONN_ID,
            sql=count_medals_sql(medal),
        )
        for medal in MEDALS
    ]

    # 5. Затримка — запускається, якщо хоча б одне з трьох завдань виконалось успішно
    generate_delay_op = PythonOperator(
        task_id="generate_delay",
        python_callable=generate_delay,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # 6. Сенсор: найновіший запис не старший за 30 секунд.
    # SQL повертає 1 (успіх), якщо різниця між NOW() і MAX(created_at) ≤ 30 с, інакше 0.
    # Сенсор перевіряє умову кожні 5 с і падає, якщо за 30 с вона так і не виконалась.
    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=MYSQL_CONN_ID,
        sql=f"""
            SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= 30
            FROM {RESULTS_TABLE};
        """,
        mode="poke",
        poke_interval=5,
        timeout=30,
    )

    # Порядок виконання
    create_table >> pick_medal_op >> pick_medal_task_op >> calc_tasks
    calc_tasks >> generate_delay_op >> check_for_correctness
