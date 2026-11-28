# goit-de-hw-07 — Apache Airflow

DAG `gu17ya_medals_dag` (файл `dags/gu17ya_medals_dag.py`) рахує кількість медалей обраного типу в `olympic_dataset.athlete_event_results`, записує результат у таблицю `gu17ya.hw_dag_results` і перевіряє сенсором, що запис справді з'явився.

## Середовище

DAG запускався локально в Docker (`docker-compose.yml`):

- **MySQL 8.4** — база `olympic_dataset` з таблицею `athlete_event_results` (скрипт `mysql-init/01_olympic_dataset.sh`: реальний датасет, якщо покласти `data/athlete_event_results.csv`, інакше — згенеровані тестові дані);
- **Airflow 3.1** (`airflow standalone`) — DAG'и монтуються з папки `dags/`, Connection `goit_mysql_db` задається змінною середовища.

```bash
docker compose up -d
# Airflow UI: http://localhost:8080
```

## Завдання DAG

| # | Task | Оператор | Що робить |
|---|---|---|---|
| 1 | `create_table` | SQLExecuteQueryOperator | `CREATE TABLE IF NOT EXISTS` з полями `id` (AUTO_INCREMENT, PK), `medal_type`, `count`, `created_at` |
| 2 | `pick_medal` | PythonOperator | випадково обирає `Bronze`, `Silver` або `Gold` |
| 3 | `pick_medal_task` | BranchPythonOperator | запускає лише `calc_<медаль>`, інші два завдання — *skipped* |
| 4 | `calc_Bronze` / `calc_Silver` / `calc_Gold` | SQLExecuteQueryOperator | `COUNT(*)` записів з відповідною медаллю → `INSERT` у таблицю разом з типом медалі та `NOW()` |
| 5 | `generate_delay` | PythonOperator | `time.sleep(n)`; `trigger_rule = one_success` — запускається, якщо одне з трьох завдань виконалось успішно |
| 6 | `check_for_correctness` | SqlSensor | перевіряє, що `NOW() - MAX(created_at) ≤ 30 с`; інакше після 30 с очікування падає |

Затримка задається параметром DAG `delay_seconds` (за замовчуванням 5 с). Для демонстрації падіння сенсора DAG запускався з `{"delay_seconds": 35}`.

## Скриншоти

### Граф DAG
![](screenshots/p1_graph.png)

### Успішні та невдалі запуски (затримка 5 с і 35 с)
![](screenshots/p2_grid.png)

### Дані в таблиці
![](screenshots/p3_table.png)
