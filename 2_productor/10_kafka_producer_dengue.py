#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse
import json
import random
import time
from datetime import datetime

import pandas as pd
from kafka import KafkaProducer


# ---------------------------
# Utilidades
# ---------------------------

def start_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode('utf-8') if k is not None else None,
        # default=str para serializar tipos numpy/NaT sin fallar
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode('utf-8'),
        linger_ms=50,
        acks='1'
    )


def derive_event_ts(row: dict) -> str:
    """Devuelve ISO timestamp. Usa a_o_reporte + semana_epidemiol_gica si existen; si no, now()."""
    y = row.get('a_o_reporte')
    w = row.get('semana_epidemiol_gica')
    try:
        y = int(y) if y is not None and str(y).strip() != '' else None
    except Exception:
        y = None
    try:
        w = int(w) if w is not None and str(w).strip() != '' else None
    except Exception:
        w = None
    try:
        if y and w and 1 <= w <= 53:
            dt = datetime.fromisocalendar(y, w, 1)  # lunes de la semana ISO
            return dt.isoformat()
    except Exception:
        pass
    return datetime.utcnow().isoformat()


# ---------------------------
# Lectura Parquet
# ---------------------------

def read_parquet(path: str) -> pd.DataFrame:
    """Lee Parquet (archivo o carpeta). Intenta pandas.read_parquet y luego pyarrow.dataset."""
    try:
        return pd.read_parquet(path, engine='pyarrow')
    except Exception:
        import pyarrow.dataset as ds
        table = ds.dataset(path, format='parquet').to_table()
        return table.to_pandas()


# ---------------------------
# Main
# ---------------------------

def main():
    ap = argparse.ArgumentParser(description='Generador de eventos dengue → Kafka (SOLO Parquet)')
    ap.add_argument('--parquet', required=True, help='Ruta al folder/archivo Parquet (p.ej., cleaned)')
    ap.add_argument('--bootstrap', default='localhost:9092', help='Bootstrap servers Kafka (host:port)')
    ap.add_argument('--topic', default='dengue_caqueta', help='Topic destino')
    ap.add_argument('--rate', type=int, default=10, help='Eventos por segundo')
    ap.add_argument('--shuffle', action='store_true', help='Barajar el dataset antes de enviar')
    ap.add_argument('--loop', action='store_true', help='Repetir indefinidamente')
    args = ap.parse_args()

    # Leer Parquet
    df = read_parquet(args.parquet)

    # Asegurar tipos básicos donde aplica
    for col in ['codigo_evento', 'a_o_reporte', 'semana_epidemiol_gica', 'edad']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='ignore')

    records = df.to_dict(orient='records')

    if args.shuffle:
        random.shuffle(records)

    producer = start_producer(args.bootstrap)

    print(f"[INFO] Fuente Parquet cargada: {len(records)} registros. Enviando a '{args.topic}' @ {args.rate} eps. Ctrl+C para salir.")

    try:
        cursor = 0
        while True:
            start = time.time()
            for _ in range(args.rate):
                if args.loop:
                    idx = random.randint(0, len(records) - 1)
                else:
                    if cursor >= len(records):
                        print("[INFO] Fin de datos. Saliendo.")
                        raise KeyboardInterrupt
                    idx = cursor
                    cursor += 1
                row = records[idx]
                payload = dict(row)
                if 'event_ts' not in payload or pd.isna(payload.get('event_ts')):
                    payload['event_ts'] = derive_event_ts(row)
                key = row.get('municipio_reporte') or row.get('departamento_reporte') or row.get('id')
                producer.send(args.topic, key=str(key) if key is not None else None, value=payload)
            producer.flush()
            elapsed = time.time() - start
            time.sleep(max(0.0, 1.0 - elapsed))
    except KeyboardInterrupt:
        print("\n[INFO] Terminando productor.")
    finally:
        producer.close()


if __name__ == '__main__':
    main()
