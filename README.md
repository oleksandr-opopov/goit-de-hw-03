# goit-de-hw-03 — Аналіз даних у PySpark

Скрипт [`main.py`](main.py) виконує всі 6 кроків завдання над `data/input/csv/{users,purchases,products}.csv`.
Сума покупки = `quantity * price`.

## Запуск

```bash
python -m venv .venv && .venv/bin/pip install pyspark
.venv/bin/python main.py
```

## Результати

| Крок | Скриншот |
|---|---|
| 1. Завантаження CSV | [p1_load_data.png](screenshots/p1_load_data.png) |
| 2. Видалення рядків з пропусками | [p2_drop_na.png](screenshots/p2_drop_na.png) |
| 3. Сума покупок за категоріями | [p3_total_by_category.png](screenshots/p3_total_by_category.png) |
| 4. Сума покупок за категоріями, вік 18–25 | [p4_total_by_category_18_25.png](screenshots/p4_total_by_category_18_25.png) |
| 5. Частка категорій у витратах 18–25, % | [p5_share_18_25.png](screenshots/p5_share_18_25.png) |
| 6. Топ-3 категорії, вік 18–25 | [p6_top3_18_25.png](screenshots/p6_top3_18_25.png) |

Топ-3 для 18–25 років: **Home 29.9%**, **Sports 25.71%**, **Electronics 20.67%**.

## Інші формати Spark і бенчмарк

[`transform.py`](transform.py) конвертує дані в CSV, JSON, Parquet, ORC, Avro та XML
(`data/input|temp|output/<format>`), повторює аналіз у кожному форматі, перевіряє збіг результатів і робить бенчмарк.
Детальний опис форматів і результати бенчмарку — у [DETAILS.md](DETAILS.md).

```bash
.venv/bin/python transform.py
```
