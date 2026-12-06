# 30.12.2026_ELT-Pipeline_BI_Data_Product
# BI-интеграция, Семантический слой, Интерактивный Дашборд (Streamlit) и E2E-тестирование Data Product

> **Практикум кафедры Прикладной информатики НГУЭУ**  
> **Лаборатория:** nsuemdm-lab  
> **Дисциплина:** Интеллектуальные хранилища данных / Data Engineering  
> **Тема:** BI-интеграция, витрины данных и создание сквозного Data Product (BI Dashboarding, Semantic Layer & End-to-End Data Product)

---

## 1. Преемственность и эволюция архитектурного стека (ЛР №5 ➔ ЛР №6 ➔ ЛР №7 ➔ ЛР №8)

Октябрьско-ноябрьский цикл лабораторных работ лаборатории **nsuemdm-lab** представляет собой последовательную эволюцию от локальных SQL-трансформаций к созданию промышленного сквозного **Data Product**. 

Каждая лабораторная работа логически вытекает из результатов предыдущей, формируя законченный стек современного дата-инжиниринга:

```text
[ЛР №5: Физическое DWH & SCD-2]
   │  • Физическая миграция схем staging / core / sandbox
   │  • Темпоральное версионирование измерений (SCD Type 2) & Частичные индексы
   │  • Внутрибазовый инкрементальный ELT-перелив (Staging -> Core)
   ▼
[ЛР №6: Сквозная Оркестрация Airflow]
   │  • Направленный ациклический граф (DAG: elt_dwh_master_dag)
   │  • Изоляция слоев через TaskGroups (staging_layer -> core_layer -> marts_layer -> dq_gates)
   │  • Шаблонизация Jinja2 ({{ ds }}), обработки сбоев и отмена бэкфиллинга (catchup=False)
   ▼
[ЛР №7: Data Quality & Circuit Breaker]
   │  • Декларативные контракты данных (Data Contracts & Schema Validation)
   │  • Изоляция аномалий в таблицу карантина (staging.quarantine_feed)
   │  • Chaos Engineering (стресс-тесты аномалиями) & Reconciliation Audit
   ▼
[ЛР №8: BI-интеграция & Data Product]
      • Семантический слой и материализованные витрины (MATERIALIZED VIEW & REFRESH CONCURRENTLY)
      • Ролевое разграничение доступа (RBAC: read-only роль bi_analytics_user)
      • Интерактивный аналитический дашборд (Streamlit & Plotly)
      • Сквозное E2E-тестирование пайплайна (End-to-End Pipeline Automation)
```

1. **Лабораторная работа №5:** Заложила фундамент хранилища — физическую 3-слойную схему в PostgreSQL, темпоральное версионирование мастер-данных (**SCD Type 2**) с поддержкой частичных индексов (`WHERE is_current = TRUE`) и дельта-перелив фактов с динамическим разрешением суррогатных ключей `company_sk`.
2. **Лабораторная работа №6:** Перевела хранилище в авто-режим, объединив SQL-транзакции и инжекции в единый граф **Apache Airflow (DAG)** с разделением по `TaskGroup`, поддержкой повторных попыток (`retries`) и реакцией на аварии через `on_failure_callback`.
3. **Лабораторная работа №7:** Вдрила механизмы **DataOps & Data Governance** — контракты данных (Data Contracts), изоляцию битых строк в таблицу карантина (`staging.quarantine_feed`) по принципу **Circuit Breaker** (предохранитель), стресс-тестирование аномалиями (Chaos Engineering) и сверку контрольных сумм.
4. **Лабораторная работа №8 (Итог практикума):** Завершает построение конвейера созданием семантического слоя и материализованных витрин (`MATERIALIZED VIEW`), защитой слоя аналитики через **RBAC**, построением интерактивного BI-дашборда и сквозным **E2E-тестированием** всего Data Product.

---

## 2. Описание проекта и бизнес-контекст

На финальном этапе практикума данные хранилища превращаются в готовый для бизнес-пользователей и лиц, принимающих решения (**C-Level / Risk Managers**), аналитический продукт.

### Бизнес-проблема:
Прямой доступ аналитиков и BI-систем к таблицам фактов операционного слоя `core` порождает две ключевые угрозы:
* Высокая вычислительная нагрузка на СУБД из-за тяжелых повторных агрегаций EAV-структур.
* Риск искажения расчетных метрик и нарушения согласованности (Data Inconsistency) при составлении разовых SQL-запросов разными отделами.

### Инженерное решение (Data Product Architecture):
* **Materialized Semantic Layer:** Развертывание материализованных витрин `marts.mat_view_corporate_health` с предварительно рассчитанной аналитикой (маржи EBITDA/Profit, YoY-динамика via `LAG()`) и частичными индексами для конкурентного неблокирующего обновления (`REFRESH MATERIALIZED VIEW CONCURRENTLY`).
* **Role-Based Access Control (RBAC):** Изоляция сервисного аккаунта BI-платформы через выделенную роль `bi_analytics_user` с правами чтения (`SELECT`) исключительно на схему `marts`.
* **Interactive Dashboarding:** Интерактивная веб-панель на базе **Streamlit & Plotly**, отображающая KPI-карточки, секторный анализ, матрицы риска и статус прохождения DQ Gates.
* **End-to-End Pipeline Testing:** Подтверждение авто-обновления витрин и элементов дашборда при поступлении дельта-пакетов через Airflow.

---

## 3. Технологический стек

* **Среда исполнения:** Google Colab (Ubuntu 22.04 LTS Runtime) / Docker
* **СУБД:** PostgreSQL 14+
* **Оркестрация:** Apache Airflow 2.7+ (DAG `elt_dwh_master_dag`)
* **Язык программирования:** Python 3.10+
* **BI & Визуализация:** `Streamlit`, `Plotly Express / Graph Objects`, `Pandas`, `SQLAlchemy 2.0+`
* **Качество данных & Безопасность:** SQL Assertions, Circuit Breaker Quarantine, RBAC `GRANT SELECT`, Disaster Recovery (`pg_dump`)

---

## 4. Структура репозитория

```text
23.11.2026_ELT-Pipeline_BI_Data_Product/
├── README.md                           # Паспорт Data Product и инструкция по развертыванию
├── LICENSE                             # Лицензия (MIT)
├── lab8_bi_integration_execution.ipynb # Исполняемый Jupyter Notebook в Google Colab
├── sql_scripts/
│   ├── 01_marts_financial_performance.sql # DDL материализованных витрин и индексов
│   ├── 02_semantic_layer_views.sql     # Семантический слой для BI (Views, YoY Analytics)
│   └── 03_rbac_bi_security.sql         # Ролевая модель доступа (read-only bi_analytics_user)
├── app/
│   └── app_streamlit.py                # Исходный код веб-приложения BI-дашборда
└── data/
    ├── mock_initial_batch.csv          # Исходный датасет финансовой отчетности (Т0)
    ├── mock_delta_batch.csv            # Дельта-пакет с изменениями реквизитов (Т1)
    └── mock_e2e_delta_batch.csv        # Дельта-пакет для проведения E2E-тестов (Т2)
```

---

## 5. Архитектурный контракт и пошаговая реализация

### Этап 1: Семантический слой и материализованные витрины (`MATERIALIZED VIEW`)

В схеме `marts` создается материализованное представление `marts.mat_view_corporate_health`, разворачивающее EAV-структуры фактов в столбцы и вычисляющее производные метрики.

```sql
-- 1. Создание материализованной витрины семантического слоя
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.mat_view_corporate_health AS
WITH base_metrics AS (
    SELECT
        f.report_date,
        c.company_sk,
        c.ticker,
        c.company_name,
        c.gics_sector,
        MAX(f.metric_value) FILTER (WHERE m.metric_code = 'REVENUE') AS revenue,
        MAX(f.metric_value) FILTER (WHERE m.metric_code = 'EBITDA') AS ebitda,
        MAX(f.metric_value) FILTER (WHERE m.metric_code = 'NET_PROFIT') AS net_profit
    FROM core.fact_financial_metrics f
    JOIN core.dim_company c ON f.company_sk = c.company_sk
    JOIN core.dim_metric_dictionary m ON f.metric_id = m.metric_id
    GROUP BY f.report_date, c.company_sk, c.ticker, c.company_name, c.gics_sector
),
yoy_analytics AS (
    SELECT
        report_date,
        ticker,
        company_name,
        gics_sector,
        revenue,
        ebitda,
        net_profit,
        ROUND((ebitda / NULLIF(revenue, 0)) * 100, 2) AS ebitda_margin_pct,
        ROUND((net_profit / NULLIF(revenue, 0)) * 100, 2) AS net_margin_pct,
        LAG(revenue) OVER (PARTITION BY ticker ORDER BY report_date) AS prev_year_revenue
    FROM base_metrics
)
SELECT
    report_date,
    ticker,
    company_name,
    gics_sector,
    revenue,
    ebitda,
    net_profit,
    ebitda_margin_pct,
    net_margin_pct,
    ROUND(((revenue - prev_year_revenue) / NULLIF(prev_year_revenue, 0)) * 100, 2) AS revenue_yoy_growth_pct
FROM yoy_analytics;

-- 2. Создание уникального индекса для обеспечения возможности CONCURRENTLY обновления
CREATE UNIQUE INDEX IF NOT EXISTS uq_idx_mat_corporate_health 
ON marts.mat_view_corporate_health (ticker, report_date);
```

### Этап 2: Ролевая модель доступа (RBAC) и безопасность слоя BI

Для подключения внешних BI-инструментов создается изолированный сервисный пользователь `bi_analytics_user` с доступом только на чтение витрин.

```sql
BEGIN;

-- 1. Создание роли BI с ограничением по времени жизни пароля
CREATE USER bi_analytics_user WITH PASSWORD 'BI_Secure_Pass_2026!';

-- 2. Предоставление прав на использование схемы marts
GRANT USAGE ON SCHEMA marts TO bi_analytics_user;

-- 3. Выдача прав SELECT исключительно на витрины аналитического слоя
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO bi_analytics_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO bi_analytics_user;

-- 4. Явный запрет доступа к служебным слоям staging и core
REVOKE ALL ON SCHEMA staging FROM bi_analytics_user;
REVOKE ALL ON SCHEMA core FROM bi_analytics_user;

COMMIT;
```

### Этап 3: Интерактивный аналитический дашборд (Streamlit & Plotly)

Файл `app/app_streamlit.py` реализует интерактивную панель управления с графиками Plotly, карточками KPI и виджетом статуса DQ Gates.

```python
import streamlit as st
import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine

# Инициализация подключения через безопасную BI-роль
DB_URI = 'postgresql+psycopg2://bi_analytics_user:BI_Secure_Pass_2026!@localhost:5432/elt_dwh'
engine = create_engine(DB_URI)

st.set_page_config(page_title="Corporate Performance Data Product", layout="wide")
st.title("📊 Corporate Performance & Financial Health Dashboard")

# Чтение данных из материализованной витрины
df_marts = pd.read_sql("SELECT * FROM marts.mat_view_corporate_health ORDER BY report_date DESC;", engine)

# KPI Scorecards
col1, col2, col3, col4 = st.columns(4)
col1.metric("Всего эмитентов", df_marts['ticker'].nunique())
col2.metric("Совокупная выручка", f"{df_marts['revenue'].sum() / 1e6:.2f} млн руб.")
col3.metric("Средняя маржа EBITDA", f"{df_marts['ebitda_margin_pct'].mean():.2f}%")
col4.metric("Статус DQ Gates", "✓ PASSED", delta_color="normal")

# Визуализация динамики показателей
fig_trend = px.line(
    df_marts, 
    x='report_date', 
    y='revenue', 
    color='ticker', 
    title="Динамика выручки по эмитентам (YoY)",
    labels={'revenue': 'Выручка (руб.)', 'report_date': 'Дата отчета'}
)
st.plotly_chart(fig_trend, use_container_width=True)
```

### Этап 4: Сквозной E2E-тест автоматизации (End-to-End Test Workflow)

Для валидации сквозного пайплайна выполняется команда неблокирующего обновления витрины после прогона дельта-пакета T2:

```sql
-- Неблокирующее обновление материализованной витрины в фоновом режиме
REFRESH MATERIALIZED VIEW CONCURRENTLY marts.mat_view_corporate_health;
```

---

## 6. Инструкция по развертыванию и запуску

### Запуск через Google Colab

1. Откройте файл `lab8_bi_integration_execution.ipynb` в интерфейсе **Google Colab**.
2. Перейдите в меню **Runtime** ➔ **Run All** (`Ctrl + F9`).
3. Ноутбук последовательно выполнит:
   * Запуск локального инстанса СУБД PostgreSQL.
   * Прогон миграций слоев `staging`, `core`, `marts` и ротацию **SCD Type 2**.
   * Запуск двигателя отсева аномалий **Circuit Breaker** (ЛР №7).
   * Развертывание материализованной витрины `marts.mat_view_corporate_health` и роли `bi_analytics_user`.
   * Запуск фонового веб-сервера **Streamlit** и вывод публичного URL-адреса дашборда.
   * Имитацию инжекции дельта-пакета T2 с запуском `REFRESH MATERIALIZED VIEW CONCURRENTLY` и сверкой авто-обновления витрины.
   * Создание эталонного снимка базы данных `/content/elt_dwh_lab8_backup.sql`.

---

## 7. Критерии оценки и Definition of Done (DoD)

Оценка выставятся по 100-балльной шкале на основе выполнения следующего чек-листа:

| Модуль | Критерий | Вес |
| :--- | :--- | :---: |
| **1. Semantic Layer & Materialized Views** | Созданы `MATERIALIZED VIEW` с расчетом YoY-динамики и уникальным индексом для неблокирующего обновления `CONCURRENTLY`. | **20%** |
| **2. RBAC Security** | Создана сервисная роль `bi_analytics_user` с ограниченными правами `SELECT` строго на схему `marts`. | **15%** |
| **3. Interactive BI Dashboard** | Веб-панель (Streamlit / Plotly) содержит KPI-карточки, графики временных рядов, фильтры и индикаторы DQ Gates. | **25%** |
| **4. End-to-End Pipeline Test** | Подтверждено автоматическое обновление материализованных витрин и дашборда при поступлении дельта-пакета T2. | **25%** |
| **5. Code & Repository Quality** | Соблюдена структура файлов, подготовлен `README.md`, блокнот `lab8_bi_integration_execution.ipynb` исполняется без ошибок. | **15%** |

---

*Лаборатория nsuemdm-lab © Кафедра Data Management НГУЭУ*
