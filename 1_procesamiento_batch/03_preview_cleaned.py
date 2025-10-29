#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Preview de carpeta Parquet (cleaned)")
    parser.add_argument("--input", default="salida/proyectoX/cleaned", help="Ruta al folder Parquet (default: salida/proyectoX/cleaned)")
    parser.add_argument("--rows", type=int, default=5, help="Número de filas a mostrar (default: 5)")
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("PreviewCleanedParquet")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    df_clean = spark.read.parquet(args.input)

    print("[INFO] Esquema del dataset limpio:")
    df_clean.printSchema()

    print(f"[INFO] Primeras {args.rows} filas (sin truncar):")
    df_clean.show(args.rows, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
