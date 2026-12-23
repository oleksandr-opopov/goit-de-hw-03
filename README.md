# goit-de-hw-03 — Аналіз даних у PySpark

Домашнє завдання №3 курсу Data Engineering (GoIT Neoversity): обробка трьох CSV-файлів у Apache Spark
та аналіз витрат покупців за категоріями товарів.

**Головний результат** — топ-3 категорії за часткою витрат покупців віком 18–25 років:

| Місце | Категорія | Частка витрат |
|---|---|---|
| 1 | Home | 29.9 % |
| 2 | Sports | 25.71 % |
| 3 | Electronics | 20.67 % |

## Зміст

- [Що є в репозиторії](#що-є-в-репозиторії)
- [Вхідні дані](#вхідні-дані)
- [Встановлення та запуск](#встановлення-та-запуск)
- [main.py — розв'язання завдання по кроках](#mainpy--розвязання-завдання-по-кроках)
- [transform.py — інші формати Spark і бенчмарк](#transformpy--інші-формати-spark-і-бенчмарк)
- [Скриншоти](#скриншоти)

## Що є в репозиторії

```
goit-de-hw-03/
├── main.py                     розв'язання завдання: кроки 1–6
├── transform.py                додатково: ті самі обчислення в 6 форматах Spark + бенчмарк
├── DETAILS.md                  детальний опис форматів і результатів бенчмарку
├── README.md                   цей файл
├── data/
│   └── input/csv/              вхідні файли завдання
│       ├── users.csv
│       ├── purchases.csv
│       └── products.csv
└── screenshots/                скриншоти виводу df.show()
    ├── p1_load_data.png        крок 1
    ├── p2_drop_na.png          крок 2
    ├── p3_total_by_category.png         крок 3
    ├── p4_total_by_category_18_25.png   крок 4
    ├── p5_share_18_25.png      крок 5
    ├── p6_top3_18_25.png       крок 6
    └── extra/                  скриншоти для transform.py
        ├── transform_formats_check.png
        └── benchmark.png
```

| Файл | Що робить | Обов'язковий для ДЗ |
|---|---|---|
| [`main.py`](main.py) | Читає CSV, очищає дані, рахує суми й частки, виводить кожен крок через `df.show()` | так |
| [`screenshots/p1_…p6_`](screenshots/) | Вивід `main.py`, по одному скриншоту на кожен крок | так |
| [`transform.py`](transform.py) | Конвертує дані в CSV, JSON, Parquet, ORC, Avro, XML, повторює аналіз у кожному форматі, перевіряє, що результати однакові, і вимірює швидкість | ні, додатково |
| [`DETAILS.md`](DETAILS.md) | Опис кожного формату (тип, схема, стиснення, плюси й мінуси) і висновки бенчмарку | ні, додатково |

Каталоги `data/input/<format>/`, `data/temp/`, `data/output/` створює `transform.py` під час запуску,
тому в git їх немає (`.gitignore`).

## Вхідні дані

| Файл | Колонки | Рядків | Рядків з пропусками |
|---|---|---:|---:|
| `users.csv` | `user_id`, `name`, `age`, `email` | 100 | 5 |
| `purchases.csv` | `purchase_id`, `user_id`, `product_id`, `date`, `quantity` | 200 | 5 |
| `products.csv` | `product_id`, `product_name`, `category`, `price` | 50 | 3 |

**Сума покупки** = `quantity × price` (кількість одиниць × ціна за одиницю).

## Встановлення та запуск

Потрібні Python 3 і Java 17+ (перевірено на Python 3.13, Java 25, PySpark 4.3.0).

```bash
python -m venv .venv
.venv/bin/pip install pyspark
.venv/bin/python main.py
```

Для `transform.py` додатково нічого встановлювати не треба: модуль Avro (`spark-avro`) Spark
сам завантажить із Maven Central під час першого запуску.

```bash
.venv/bin/python transform.py          # 1 000 000 покупок, 3 прогони на формат (~1 хв)
.venv/bin/python transform.py 1 1      # оригінальні 200 покупок, 1 прогін
```

## main.py — розв'язання завдання по кроках

### Крок 1. Завантаження даних

Кожен CSV-файл читається в окремий DataFrame. `inferSchema=True` визначає типи колонок
(`int`, `double`, `date`), щоб далі можна було рахувати.

```python
users_df = spark.read.csv("data/input/csv/users.csv", header=True, inferSchema=True)
purchases_df = spark.read.csv("data/input/csv/purchases.csv", header=True, inferSchema=True)
products_df = spark.read.csv("data/input/csv/products.csv", header=True, inferSchema=True)
```

Результат: users — 100, purchases — 200, products — 50 рядків.

![Крок 1](screenshots/p1_load_data.png)

### Крок 2. Очищення даних

Видаляються всі рядки, в яких є хоча б одне порожнє значення.

```python
users_df = users_df.dropna()
purchases_df = purchases_df.dropna()
products_df = products_df.dropna()
```

Результат: users — 95 (−5), purchases — 195 (−5), products — 47 (−3) рядків.

![Крок 2](screenshots/p2_drop_na.png)

Далі покупки об'єднуються з продуктами (щоб отримати категорію і ціну) та з користувачами
(щоб отримати вік). Inner join також відкидає покупки, чий користувач або продукт був видалений на кроці 2.

```python
sales_df = (
    purchases_df.join(products_df, "product_id")
    .join(users_df, "user_id")
    .withColumn("amount", F.col("quantity") * F.col("price"))
)
```

### Крок 3. Загальна сума покупок за категоріями

```python
total_by_category = (
    sales_df.groupBy("category")
    .agg(F.round(F.sum("amount"), 2).alias("total_amount"))
    .orderBy(F.desc("total_amount"))
)
```

| Категорія | Сума |
|---|---:|
| Sports | 1755.5 |
| Home | 1438.9 |
| Electronics | 1141.9 |
| Clothing | 696.1 |
| Beauty | 441.7 |

![Крок 3](screenshots/p3_total_by_category.png)

### Крок 4. Сума покупок за категоріями для віку 18–25

`between(18, 25)` включає обидві межі, тобто покупців віком рівно 18 і рівно 25 років.

```python
young_by_category = (
    sales_df.filter(F.col("age").between(18, 25))
    .groupBy("category")
    .agg(F.round(F.sum("amount"), 2).alias("total_amount_18_25"))
    .orderBy(F.desc("total_amount_18_25"))
)
```

| Категорія | Сума (18–25) |
|---|---:|
| Home | 361.1 |
| Sports | 310.5 |
| Electronics | 249.6 |
| Clothing | 245.0 |
| Beauty | 41.4 |

![Крок 4](screenshots/p4_total_by_category_18_25.png)

### Крок 5. Частка кожної категорії у витратах групи 18–25

Сума категорії ділиться на загальні витрати групи 18–25 (1207.6), множиться на 100
і округлюється до двох знаків після коми.

```python
young_total = young_by_category.agg(F.sum("total_amount_18_25")).first()[0]
young_share = young_by_category.withColumn(
    "percentage", F.round(F.col("total_amount_18_25") / young_total * 100, 2)
)
```

| Категорія | Сума (18–25) | Частка, % |
|---|---:|---:|
| Home | 361.1 | 29.9 |
| Sports | 310.5 | 25.71 |
| Electronics | 249.6 | 20.67 |
| Clothing | 245.0 | 20.29 |
| Beauty | 41.4 | 3.43 |

![Крок 5](screenshots/p5_share_18_25.png)

### Крок 6. Топ-3 категорії для віку 18–25

```python
young_share.orderBy(F.desc("percentage")).limit(3).show()
```

![Крок 6](screenshots/p6_top3_18_25.png)

### Перевірка результатів

Ті самі суми й відсотки окремо перераховано звичайним Python (модуль `csv`, без Spark) — цифри
збіглися до сотих.

## transform.py — інші формати Spark і бенчмарк

Додаткова частина, не обов'язкова для ДЗ. Скрипт показує, що той самий аналіз дає однаковий результат
незалежно від формату зберігання даних, і порівнює формати за швидкістю й розміром.

**Що відбувається для кожного з 6 форматів** (CSV, JSON, Parquet, ORC, Avro, XML):

1. Три вхідні таблиці записуються у формат → `data/input/<format>/<table>/`
2. Таблиці читаються назад повністю
3. Очищення та join зберігаються як проміжна таблиця → `data/temp/<format>/sales/`
4. Аналіз (суми та частки 18–25) рахується з проміжної таблиці
5. Результат записується → `data/output/<format>/category_share/`
6. Результат порівнюється з CSV (`assert`); тривалість кожного кроку і розмір даних іде в бенчмарк →
   `data/output/benchmark.csv`

```
data/
├── input/<format>/{users,purchases,products}/
├── temp/<format>/sales/
└── output/<format>/category_share/ + benchmark.csv
```

**Перевірка форматів.** Для кожного формату видно, з якими типами колонок Spark прочитав дані,
і що результат збігся з CSV. JSON і XML не зберігають типи, тому цілі числа читаються як `bigint`,
а в JSON дата стає рядком. Parquet, ORC і Avro зберігають схему у файлі.

![Перевірка форматів](screenshots/extra/transform_formats_check.png)

**Бенчмарк** на 1 000 000 покупок (200 оригінальних рядків × 5000), медіана з 3 прогонів, секунди;
Apple M4 Pro, Spark у локальному режимі:

![Бенчмарк](screenshots/extra/benchmark.png)

| Формат | Разом, с | Аналіз, с | Вхідні дані, МБ |
|---|---:|---:|---:|
| Avro | 0.893 | 0.159 | 7.36 |
| Parquet | 0.909 | 0.109 | 4.15 |
| ORC | 0.990 | 0.167 | 0.07 |
| CSV | 1.187 | 0.230 | 24.32 |
| JSON | 1.236 | 0.287 | 80.31 |
| XML | 2.174 | 0.712 | 181.97 |

Коротко: колонковий Parquet найшвидший для аналітичного запиту і в 5.9 раза менший за CSV;
XML найповільніший і найбільший. Надзвичайно малий розмір ORC пояснюється тим, що тестові дані — це
повтори тих самих 200 рядків. Повний опис форматів, методики та висновків — у [DETAILS.md](DETAILS.md).

## Скриншоти

Усі скриншоти лежать у каталозі [`screenshots/`](screenshots/). Назва кожного починається з номера кроку
завдання (`p3_` — крок 3). Скриншоти показують вивід `df.show()` з `main.py`.

| Крок | Файл |
|---|---|
| 1. Завантаження CSV | [`p1_load_data.png`](screenshots/p1_load_data.png) |
| 2. Видалення рядків з пропусками | [`p2_drop_na.png`](screenshots/p2_drop_na.png) |
| 3. Сума покупок за категоріями | [`p3_total_by_category.png`](screenshots/p3_total_by_category.png) |
| 4. Сума за категоріями, вік 18–25 | [`p4_total_by_category_18_25.png`](screenshots/p4_total_by_category_18_25.png) |
| 5. Частка категорій у витратах 18–25 | [`p5_share_18_25.png`](screenshots/p5_share_18_25.png) |
| 6. Топ-3 категорії, вік 18–25 | [`p6_top3_18_25.png`](screenshots/p6_top3_18_25.png) |
| transform.py: перевірка форматів | [`extra/transform_formats_check.png`](screenshots/extra/transform_formats_check.png) |
| transform.py: бенчмарк | [`extra/benchmark.png`](screenshots/extra/benchmark.png) |
