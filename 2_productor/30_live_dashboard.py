#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import glob
import os
import time
import pandas as pd
import matplotlib.pyplot as plt


def find_latest_csv(latest_dir: str) -> str:
    files = glob.glob(os.path.join(latest_dir, 'part-*.csv'))
    if not files:
        return None
    return max(files, key=os.path.getmtime)


def main():
    ap = argparse.ArgumentParser(description='Dashboard simple leyendo CSV latest de Spark')
    ap.add_argument('--latest-dir', default='salida/streaming/latest_csv', help='Carpeta con el CSV más reciente (coalesce(1))')
    ap.add_argument('--interval', type=int, default=2, help='Segundos entre refrescos')
    args = ap.parse_args()

    plt.ion()
    fig, ax = plt.subplots()

    last_file = None
    print('[INFO] Esperando archivos en', args.latest_dir)

    try:
        while True:
            csv_file = find_latest_csv(args.latest_dir)
            if csv_file and csv_file != last_file:
                try:
                    df = pd.read_csv(csv_file)
                    # Esperado: columnas window_start, window_end, municipio_reporte, sexo, events, edad_promedio
                    grp = df.groupby(['municipio_reporte', 'sexo'], dropna=False)['events'].sum().reset_index()
                    grp['label'] = grp['municipio_reporte'].astype(str) + '|' + grp['sexo'].astype(str)
                    ax.clear()
                    ax.bar(grp['label'], grp['events'])
                    ax.set_title('Eventos por municipio|sexo (última ventana)')
                    ax.set_ylabel('events')
                    ax.set_xticklabels(grp['label'], rotation=90)
                    fig.tight_layout()
                    fig.canvas.draw()
                    fig.canvas.flush_events()
                    last_file = csv_file
                    print('[INFO] Refrescado con', os.path.basename(csv_file))
                except Exception as e:
                    print('[WARN] No se pudo leer/graficar:', e)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print('\n[INFO] Salida del dashboard.')


if __name__ == '__main__':
    main()
