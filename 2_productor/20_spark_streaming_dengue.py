#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse
from pyspark.sql import SparkSession, functions as F, types as T


def get_schema() -> T.StructType:
    return T.StructType([
        T.StructField('id', T.StringType(), True),
        T.StructField('codigo_evento', T.IntegerType(), True),
        T.StructField('a_o_reporte', T.IntegerType(), True),
        T.StructField('mes_reporte', T.StringType(), True),
        T.StructField('semana_epidemiol_gica', T.IntegerType(), True),
        T.StructField('edad', T.IntegerType(), True),
        T.StructField('uni_med', T.StringType(), True),
        T.StructField('nacionalidad', T.StringType(), True),
        T.StructField('sexo', T.StringType(), True),
        T.StructField('regimen_de_salud', T.StringType(), True),
        T.StructField('pertenecia_etnica', T.StringType(), True),
        T.StructField('nom_upgd', T.StringType(), True),
        T.StructField('nombre_del_evento', T.StringType(), True),
        T.StructField('pais_reporte', T.StringType(), True),
        T.StructField('departamento_reporte', T.StringType(), True),
        T.StructField('municipio_reporte', T.StringType(), True),
        T.StructField('event_ts', T.StringType(), True),  # llegará como string ISO; lo convertimos
    ])


def main():
    ap = argparse.ArgumentParser(description='Spark Streaming: Kafka → Ventanas y métricas')
    ap.add_argument('--bootstrap', default='localhost:9092')
    ap.add_argument('--topic', default='dengue_caqueta')
    ap.add_argument('--checkpoint', default='cp/dengue')
    ap.add_argument('--out', default='salida/streaming')
    ap.add_argument('--window', default='1 minute', help='Tamaño de ventana (ej. "1 minute", "5 minutes")')
    ap.add_argument('--watermark', default='10 minutes', help='Watermark sobre event_time')
    args = ap.parse_args()

    spark = (SparkSession.builder
             .appName('DengueStreaming')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')

    # 1) Fuente Kafka
    raw = (spark.readStream
           .format('kafka')
           .option('kafka.bootstrap.servers', args.bootstrap)
           .option('subscribe', args.topic)
           .option('startingOffsets', 'latest')
           .load())

    # 2) Parseo JSON
    schema = get_schema()
    json_str = raw.selectExpr("CAST(value AS STRING) as json")
    parsed = json_str.select(F.from_json(F.col('json'), schema).alias('data')).select('data.*')

    # 3) event_time como timestamp + watermark
    events = (parsed
              .withColumn('event_time', F.coalesce(F.to_timestamp('event_ts'), F.current_timestamp()))
              .drop('event_ts'))

    events = events.withWatermark('event_time', args.watermark)

    # 4) Agregaciones (ejemplos)
    # 4.1 Conteo por municipio y sexo en ventana
    agg_mun_sexo = (events
        .groupBy(F.window('event_time', args.window), 'municipio_reporte', 'sexo')
        .agg(F.count('*').alias('events'), F.avg('edad').alias('edad_promedio')))

    # 4.2 Conteo por semana epidemiológica
    agg_semana = (events
        .groupBy(F.window('event_time', args.window), 'semana_epidemiol_gica')
        .agg(F.count('*').alias('events')))

    # 5) Salidas: consola + foreachBatch (CSV único y Parquet histórico)
    console_q = (agg_mun_sexo
                 .writeStream
                 .outputMode('update')
                 .format('console')
                 .option('truncate', 'false')
                 .option('numRows', 50)
                 .start())

    out_base = args.out

    def write_batches(df, epoch_id):
        # Guardar histórico en Parquet particionado por ventana (start)
        (df
         .withColumn('window_start', F.col('window').getField('start'))
         .withColumn('window_end', F.col('window').getField('end'))
         .drop('window')
         .write.mode('append').partitionBy('window_start').parquet(f"{out_base}/agg_parquet"))
        # Exportar versión "latest" en 1 CSV (sobrescribe cada batch)
        (df
         .withColumn('window_start', F.col('window').getField('start'))
         .withColumn('window_end', F.col('window').getField('end'))
         .drop('window')
         .coalesce(1)
         .write.mode('overwrite').option('header', True)
         .csv(f"{out_base}/latest_csv"))

    file_q = (agg_mun_sexo
              .writeStream
              .outputMode('update')
              .foreachBatch(write_batches)
              .option('checkpointLocation', args.checkpoint)
              .start())

    # También podrías escribir agg_semana si lo necesitas (similar a agg_mun_sexo)

    spark.streams.awaitAnyTermination()


if __name__ == '__main__':
    main()
