#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import os
import re
from typing import List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T


# ---------------------------
# Utilidades de limpieza
# ---------------------------

def sanitize_column(name: str) -> str:
    name = name.strip()
    name = name.replace('%', 'pct').replace('#', 'num')
    name = re.sub(r"[^0-9a-zA-Z_]+", "_", name)
    name = re.sub(r"_{2,}", "_", name)
    return name.strip('_').lower()


def sanitize_columns(df: DataFrame) -> DataFrame:
    for old in df.columns:
        new = sanitize_column(old)
        if new != old:
            df = df.withColumnRenamed(old, new)
    return df


def trim_string_columns(df: DataFrame) -> DataFrame:
    str_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for c in str_cols:
        df = df.withColumn(c, F.trim(F.regexp_replace(F.col(c), r"\s+", " ")))
    return df


def is_likely_datetime(colname: str) -> bool:
    return bool(re.search(r"date|fecha|fech|fch|time|timestamp", colname, re.IGNORECASE))


def try_parse_datetime(df: DataFrame, col: str) -> DataFrame:
    patterns = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd'T'HH:mm:ss'Z'",
        "yyyy-MM-dd",
        "dd/MM/yyyy HH:mm:ss",
        "dd/MM/yyyy",
        "MM/dd/yyyy HH:mm:ss",
        "MM/dd/yyyy",
    ]
    parsed = None
    for p in patterns:
        cand = F.to_timestamp(F.col(col), p)
        parsed = cand if parsed is None else F.coalesce(parsed, cand)
    return df.withColumn(col + "_ts", parsed)


def clean_transform(df: DataFrame, drop_duplicates: bool, pk: str, simple_impute: bool) -> DataFrame:
    # 1) Nombres de columnas
    df = sanitize_columns(df)
    # 2) Trim strings
    df = trim_string_columns(df)
    # 3) Parseo de fechas a *_ts
    for c in df.columns:
        if is_likely_datetime(c):
            df = try_parse_datetime(df, c)
    # 4) Deduplicación
    if drop_duplicates:
        if pk:
            pks = [sanitize_column(x) for x in pk.split(',')]
            for p in pks:
                if p not in df.columns:
                    raise ValueError(f"La PK '{p}' no existe en las columnas: {df.columns}")
            df = df.dropDuplicates(pks)
        else:
            df = df.dropDuplicates()
    # 5) Imputación simple
    if simple_impute:
        num_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, (T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType))]
        str_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
        for c in num_cols:
            try:
                median = df.approxQuantile(c, [0.5], 0.01)[0]
                df = df.withColumn(c, F.when(F.col(c).isNull(), F.lit(median)).otherwise(F.col(c)))
            except Exception:
                pass
        for c in str_cols:
            df = df.withColumn(c, F.when(F.col(c).isNull() | (F.col(c) == ''), F.lit('desconocido')).otherwise(F.col(c)))
    return df


# ---------------------------
# EDA
# ---------------------------

def eda_nulls(df: DataFrame) -> DataFrame:
    total = df.count()
    rows = [(c, df.filter(F.col(c).isNull()).count(), (df.filter(F.col(c).isNull()).count() / total) if total else 0.0) for c in df.columns]
    schema = T.StructType([
        T.StructField('column', T.StringType(), False),
        T.StructField('nulls', T.LongType(), False),
        T.StructField('null_pct', T.DoubleType(), False),
    ])
    return df.sparkSession.createDataFrame(rows, schema)


def eda_cardinality(df: DataFrame) -> DataFrame:
    rows = [(c, df.select(c).distinct().count()) for c in df.columns]
    schema = T.StructType([
        T.StructField('column', T.StringType(), False),
        T.StructField('distinct_count', T.LongType(), False),
    ])
    return df.sparkSession.createDataFrame(rows, schema)


def eda_numeric_stats(df: DataFrame) -> DataFrame:
    num_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, (T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType))]
    rows = []
    for c in num_cols:
        s = df.select(
            F.count(F.col(c)).alias('count'),
            F.mean(F.col(c)).alias('mean'),
            F.stddev(F.col(c)).alias('stddev'),
            F.min(F.col(c)).alias('min'),
            F.max(F.col(c)).alias('max'),
        ).first()
        q = df.approxQuantile(c, [0.25, 0.5, 0.75], 0.01)
        rows.append((c, s[0], s[1], s[2], s[3], s[4], q[0], q[1], q[2]))
    schema = T.StructType([
        T.StructField('column', T.StringType(), False),
        T.StructField('count', T.LongType(), True),
        T.StructField('mean', T.DoubleType(), True),
        T.StructField('stddev', T.DoubleType(), True),
        T.StructField('min', T.DoubleType(), True),
        T.StructField('max', T.DoubleType(), True),
        T.StructField('q25', T.DoubleType(), True),
        T.StructField('q50', T.DoubleType(), True),
        T.StructField('q75', T.DoubleType(), True),
    ])
    return df.sparkSession.createDataFrame(rows, schema)


def eda_outliers_iqr(df: DataFrame) -> DataFrame:
    num_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, (T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType))]
    rows = []
    for c in num_cols:
        try:
            q1, q3 = df.approxQuantile(c, [0.25, 0.75], 0.01)
            iqr = q3 - q1
            lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr
            below = df.filter(F.col(c) < lower).count()
            above = df.filter(F.col(c) > upper).count()
            rows.append((c, float(lower), float(upper), below, above))
        except Exception:
            rows.append((c, None, None, None, None))
    schema = T.StructType([
        T.StructField('column', T.StringType(), False),
        T.StructField('lower_fence', T.DoubleType(), True),
        T.StructField('upper_fence', T.DoubleType(), True),
        T.StructField('below', T.LongType(), True),
        T.StructField('above', T.LongType(), True),
    ])
    return df.sparkSession.createDataFrame(rows, schema)


def eda_correlations(df: DataFrame, max_cols: int) -> DataFrame:
    num_cols_all = [f.name for f in df.schema.fields if isinstance(f.dataType, (T.IntegerType, T.LongType, T.FloatType, T.DoubleType, T.DecimalType))]
    num_cols = num_cols_all[:max_cols]
    rows = []
    for i in range(len(num_cols)):
        for j in range(i + 1, len(num_cols)):
            c1, c2 = num_cols[i], num_cols[j]
            try:
                r = df.stat.corr(c1, c2)
            except Exception:
                r = None
            rows.append((c1, c2, r))
    schema = T.StructType([
        T.StructField('col_x', T.StringType(), False),
        T.StructField('col_y', T.StringType(), False),
        T.StructField('pearson', T.DoubleType(), True),
    ])
    return df.sparkSession.createDataFrame(rows, schema)


def eda_topk_categoricals(df: DataFrame, k: int = 20) -> DataFrame:
    cat_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    spark = df.sparkSession
    frames = []
    for c in cat_cols:
        topk = (df.groupBy(c).count().orderBy(F.desc('count')).limit(k)
                  .withColumnRenamed(c, 'value')
                  .withColumn('column', F.lit(c))
                  .select('column', 'value', 'count'))
        frames.append(topk)
    if not frames:
        return spark.createDataFrame([], T.StructType([
            T.StructField('column', T.StringType(), True),
            T.StructField('value', T.StringType(), True),
            T.StructField('count', T.LongType(), True),
        ]))
    out = frames[0]
    for fdf in frames[1:]:
        out = out.unionByName(fdf)
    return out


# ---------------------------
# Persistencia
# ---------------------------

def save_df(df: DataFrame, path: str, also_csv: bool = False):
    df.write.mode('overwrite').parquet(path)
    if also_csv:
        df.write.mode('overwrite').option('header', True).csv(path + '_csv')


# ---------------------------
# Main
# ---------------------------

def main():
    parser = argparse.ArgumentParser(description='Limpieza + EDA en Spark para CSV (coma)')
    parser.add_argument('--input', required=True, help='Ruta local del CSV')
    parser.add_argument('--output', required=True, help='Ruta base de salida')
    parser.add_argument('--drop-duplicates', action='store_true', help='Eliminar duplicados')
    parser.add_argument('--pk', default=None, help='Columnas PK separadas por coma para deduplicación determinística')
    parser.add_argument('--simple-impute', action='store_true', help='Imputación simple de nulos')
    parser.add_argument('--max-corr-cols', type=int, default=20, help='Máximo de columnas numéricas para correlaciones')
    parser.add_argument('--topk', type=int, default=20, help='Top-K para columnas categóricas')
    parser.add_argument('--save-csv-views', action='store_true', help='Guardar vistas EDA también en CSV')

    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName('CleanAndEDA')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')

    # 1) Lectura fija de CSV
    df_raw = (spark.read
              .option('header', True)
              .option('inferSchema', True)
              .option('sep', ',')
              .csv(args.input))

    print('[INFO] Esquema RAW:')
    df_raw.printSchema()

    # 2) Limpieza/Transformación
    df = clean_transform(df_raw, args.drop_duplicates, args.pk, args.simple_impute)
    print('[INFO] Esquema CLEAN:')
    df.printSchema()

    # 3) EDA
    nulls_df = eda_nulls(df)
    card_df = eda_cardinality(df)
    numstats_df = eda_numeric_stats(df)
    outliers_df = eda_outliers_iqr(df)
    corr_df = eda_correlations(df, max_cols=args.max_corr_cols)
    topcats_df = eda_topk_categoricals(df, k=args.topk)

    # 4) Persistencia
    cleaned_path = os.path.join(args.output, 'cleaned')
    eda_base = os.path.join(args.output, 'eda')

    df.write.mode('overwrite').parquet(cleaned_path)

    save_df(nulls_df, os.path.join(eda_base, 'nulls'), also_csv=args.save_csv_views)
    save_df(card_df, os.path.join(eda_base, 'cardinality'), also_csv=args.save_csv_views)
    save_df(numstats_df, os.path.join(eda_base, 'numeric_stats'), also_csv=args.save_csv_views)
    save_df(outliers_df, os.path.join(eda_base, 'outliers_iqr'), also_csv=args.save_csv_views)
    save_df(corr_df, os.path.join(eda_base, 'correlations'), also_csv=args.save_csv_views)
    save_df(topcats_df, os.path.join(eda_base, 'topk_categoricals'), also_csv=args.save_csv_views)

    print('[OK] Limpieza + EDA completados.')
    print(f'  - CLEANED: {cleaned_path}')
    print(f'  - EDA:     {eda_base}/*')

    spark.stop()


if __name__ == '__main__':
    main()
