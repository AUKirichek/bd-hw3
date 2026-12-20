from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import csv


def main():
    # подготовитм спарк
    spark = SparkSession.builder.appName("prepare_data").master("local[2]").getOrCreate()
    

    spark.sparkContext.setLogLevel("WARN")

    # прочитаем csv и проверим их загрузку
    try:
        tables = {}

        for name in ["bookings", "clients", "meal_plans", "room_types"]:
            tables[name] = spark.read.option("header", True).option("inferSchema", True).csv(f"/opt/airflow/data/{name}.csv")

        # объединим таблицы, чтобы обогатить данные
        enriched = tables["bookings"] \
            .join(tables["clients"], on="client_ID", how="left") \
            .join(tables["meal_plans"], on="meal_plan_id", how="left") \
            .join(tables["room_types"], on="room_type_id", how="left")



        # новые столбцы
        enriched = enriched \
            .withColumn("total_nights", F.col("weekend_nights") + F.col("week_nights")) \
            .withColumn("booking_date", F.make_date(F.col("year"), F.col("month"), F.col("date"))) \
            .withColumn("checkin_date", F.date_add(F.col("booking_date"), F.col("lead_time"))) \
            .withColumn("checkout_date", F.date_add(F.col("checkin_date"), F.col("total_nights"))) \
            .withColumn("total_guests", F.col("n_adults") + F.col("n_children")) \
            .withColumn("meal_cost_per_night", F.col("n_adults") * F.col("price_per_adult")
                        + F.col("n_children") * F.col("price_per_child")) \
            .withColumn("total_revenue", F.round(F.col("avg_room_price") * F.col("total_nights")
                        + F.col("meal_cost_per_night") * F.col("total_nights") + F.col("car_parking_space")
                        * F.col("total_nights"), 2)) \
            .withColumn("is_canceled", F.when(F.col("status") == "Canceled", 1).otherwise(0)) \
            .withColumn("is_not_canceled", F.when(F.col("is_canceled") == 1, 0).otherwise(1)) \
            .withColumn("year_month", F.date_format(F.col("booking_date"), "yyyy-MM"))

        # сохраняем новую таблицу
        with open("/opt/airflow/data/bookings_enriched.csv", "w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(enriched.columns)
            writer.writerows(enriched.toLocalIterator())
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()