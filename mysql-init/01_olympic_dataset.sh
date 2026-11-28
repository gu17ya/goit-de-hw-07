#!/bin/bash
# Створює базу olympic_dataset і таблицю athlete_event_results.
# Якщо в папці data/ лежить реальний датасет athlete_event_results.csv (Olympedia, Kaggle) —
# завантажує його. Інакше генерує тестові дані з медалями Gold / Silver / Bronze.
# Скрипт виконується автоматично лише при першому створенні контейнера MySQL.
set -e

MYSQL="mysql -uroot -p${MYSQL_ROOT_PASSWORD}"

$MYSQL <<'SQL'
CREATE DATABASE IF NOT EXISTS olympic_dataset;
CREATE TABLE IF NOT EXISTS olympic_dataset.athlete_event_results (
    edition      TEXT,
    edition_id   INT,
    country_noc  TEXT,
    sport        TEXT,
    event        TEXT,
    result_id    INT,
    athlete      TEXT,
    athlete_id   INT,
    pos          TEXT,
    medal        VARCHAR(10),
    isTeamSport  TEXT
);
SQL

if [ -f /data/athlete_event_results.csv ]; then
    echo ">>> Завантажуємо реальний датасет з /data/athlete_event_results.csv"
    $MYSQL <<'SQL'
LOAD DATA INFILE '/data/athlete_event_results.csv'
INTO TABLE olympic_dataset.athlete_event_results
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 LINES;
SQL
else
    echo ">>> CSV не знайдено — генеруємо тестові дані (100 000 рядків)"
    $MYSQL <<'SQL'
SET SESSION cte_max_recursion_depth = 200000;
INSERT INTO olympic_dataset.athlete_event_results
    (edition, edition_id, country_noc, sport, event, result_id, athlete, athlete_id, pos, medal, isTeamSport)
WITH RECURSIVE seq (n) AS (
    SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 100000
)
SELECT
    CONCAT(1896 + 4 * (n % 32), ' Summer Olympics'),
    n % 60,
    ELT(1 + n % 8, 'USA', 'GBR', 'FRA', 'GER', 'ITA', 'UKR', 'JPN', 'CAN'),
    ELT(1 + n % 6, 'Athletics', 'Swimming', 'Gymnastics', 'Rowing', 'Fencing', 'Boxing'),
    CONCAT('Event ', n % 300),
    n,
    CONCAT('Athlete ', n),
    n,
    CAST(1 + n % 20 AS CHAR),
    -- ~5% Gold, ~5% Silver, ~5% Bronze, решта — без медалі
    CASE WHEN r < 0.05 THEN 'Gold' WHEN r < 0.10 THEN 'Silver' WHEN r < 0.15 THEN 'Bronze' ELSE 'na' END,
    'False'
FROM (SELECT n, RAND() AS r FROM seq) AS t;
SQL
fi

$MYSQL -e "SELECT medal, COUNT(*) FROM olympic_dataset.athlete_event_results GROUP BY medal;"
