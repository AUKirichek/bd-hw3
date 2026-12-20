from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import csv
import os


def main():
    spark = SparkSession.builder.appName("query_6").master("local[2]").getOrCreate()

    try:
        # все брони
        bookings = spark.read \
            .option("header", True) \
            .option("inferSchema", True) \
            .csv("/opt/airflow/data/bookings_enriched.csv") 

        # подтвержденные брони, нужны, чтобы корректно посчитать загрузку по дням
        bookings_not_canceled = bookings.filter(F.col("is_not_canceled") == 1)

        # первый вопрос: минимальные и максимальные даты
        date_bounds = bookings.agg(
            F.min("booking_date").alias("min_booking_date"),
            F.max("booking_date").alias("max_booking_date"),
            F.min("checkin_date").alias("min_checkin_date"),
            F.max("checkin_date").alias("max_checkin_date"),
            F.min("checkout_date").alias("min_checkout_date"),
            F.max("checkout_date").alias("max_checkout_date"),
        )

        # второй вопрос: сгенерируем данные с помощью разворачивания последовательности, столбцу дадим название day
        calendar = spark.range(1).select(F.explode(F.sequence(F.lit("2022-01-01").cast("date"), F.lit("2026-12-12").cast("date"))).alias("day"))

        # третий и четвертый вопрос: 
        calendar = (calendar.join(
            bookings_not_canceled,
            # делаем объенение календаря и клиента по пересечению прибывания, сохраняя все дни календаря
            (F.col("day") >= F.col("checkin_date"))
            & (F.col("day") < F.col("checkout_date")),
            how="left") 
            # сделаем группы по каждому дню
            .groupby("day") 
            # посчитаем сумму всех гостей по подтвержденным броням
            .agg(F.sum("total_guests").alias("guests")) 
            #  пропуск в новом столбце - 0
            .fillna({"guests": 0})
            # четвертый вопрос: процент занятости: отель рассчитан на 300 клиентов
            .withColumn("load_pct", F.round(F.col("guests") / 300 * 100, 2))
            .orderBy("day")
        )

        # пятый вопрос: посчитать статистику
        stats = calendar.agg(
            # количество дней
            F.count("*").alias("total_days"),
            # среднее количество гостей за все дни
            F.round(F.avg("guests"), 2).alias("avg_guests"),
            # средний процент загрузки за все дни
            F.round(F.avg("load_pct"), 2).alias("avg_load_pct"),
            # минимальное количество гостей
            F.min("guests").alias("min_guests"),
            # максимальное количество гостей
            F.max("guests").alias("max_guests"),
            # количество пустых дней
            F.sum(F.when(F.col("guests") == 0, 1).otherwise(0)).alias("empty_days")
        )

        # шестой вопрос: топ-5 загруженных дней
        busiest_days = calendar \
            .orderBy(F.col("guests").desc(), "day") \
            .limit(5) 

        # шестой вопрос: топ-5 пустых дней, кроме пустых
        voidest_days = calendar \
            .filter(F.col("guests") > 0) \
            .orderBy("guests", "day") \
            .limit(5)


        # сохраним результаты
        os.makedirs("/opt/airflow/data/results", exist_ok=True)

        reports = {
            "query_6_date_bounds.csv": date_bounds,
            "query_6_calendar.csv": calendar,
            "query_6_stats.csv": stats,
            "query_6_busiest_days.csv": busiest_days,
            "query_6_voidest_days.csv": voidest_days,
        }

        for filename, table in reports.items():
            table.show(10, truncate=False)
            path = f"/opt/airflow/data/results/{filename}"
            with open(path, "w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(table.columns)
                writer.writerows(table.toLocalIterator())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()