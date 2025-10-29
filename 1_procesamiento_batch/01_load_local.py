#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Carga simple de CSV local con Spark")
    parser.add_argument("--input", required=True, help="Ruta local del archivo CSV")
    args = parser.parse_args()

    # Crear sesión de Spark
    spark = (SparkSession.builder
             .appName("LoadLocalCSV")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    # CARGA fija: CSV + coma + header + inferSchema
    df = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .option("sep", ",")
          .csv(args.input))

    # Información básica
    print("[INFO] Esquema detectado:")
    df.printSchema()

    total = df.count()
    print(f"[INFO] Filas totales: {total}")
    print(f"[INFO] Columnas ({len(df.columns)}): {df.columns}")

    print("[INFO] Primeras 20 filas:")
    df.show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
