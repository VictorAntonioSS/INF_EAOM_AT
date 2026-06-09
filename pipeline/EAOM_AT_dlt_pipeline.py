from pyspark import pipelines as dp
from pyspark.sql.functions import *


@dp.materialized_view(
    name="silver_motoristas"
)

@dp.expect("userid_valido", "userid IS NOT NULL")
@dp.expect("velocidade_valida", "speed >= 0")
@dp.expect("heart_rate_valido", "CAST(heart_rate AS DOUBLE) IS NOT NULL")

def silver_motoristas():

    return (
        spark.read.table(
            "ald_arq_lakehouse_databricks.at_assessment.bronze_motoristas"
        )
        .dropDuplicates(["recordid"])
        .withColumn(
            "heart_rate_num",
            col("heart_rate").cast("double")
        )
    )

@dp.materialized_view(
    name="quarantine_motoristas"
)
def quarantine_motoristas():

    return (
        spark.read.table(
            "ald_arq_lakehouse_databricks.at_assessment.bronze_motoristas"
        )
        .filter(
            (col("userid").isNull()) |
            (col("speed") < 0) |
            (col("heart_rate").cast("double").isNull())
        )
    )


@dp.materialized_view(
    name="gold_kpi_motoristas"
)
def gold_kpi_motoristas():

    return (
        spark.read.table("silver_motoristas")
        .groupBy("userid")
        .agg(
            avg("speed").alias("velocidade_media"),
            max("speed").alias("velocidade_maxima"),
            avg("heart_rate_num").alias("heart_rate_medio"),
            count("*").alias("qtd_eventos")
        )
    )

from pyspark import pipelines as dp
dp.create_streaming_table(
    name="veiculo_status_atual"
)

dp.apply_changes(
    target="veiculo_status_atual",
    source="status_veiculo_cdc",
    keys=["vehicle_id"],
    sequence_by="update_time",
    stored_as_scd_type=1
)