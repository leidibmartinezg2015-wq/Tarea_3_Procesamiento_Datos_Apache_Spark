### Iniciamos el servidor ZooKeeper:

sudo /opt/Kafka/bin/zookeeper-server-start.sh /opt/Kafka/config/zookeeper.properties \&

### Iniciamos el servidor Kafka:

sudo /opt/Kafka/bin/kafka-server-start.sh /opt/Kafka/config/server.properties \&

### Descargar de Dataset

Casos de Dengue Departamento del Caquetá
https://www.datos.gov.co/Salud-y-Protecci-n-Social/Casos-de-Dengue-Departamento-del-Caquet-/fhz2-4x64/about\_data

### Implementación en Spark:

Desarrollar una aplicación implementado Spark (utilizando Python) que realicen las siguientes tareas:

#### Procesamiento en batch:

1. Cargar el conjunto de datos seleccionado desde la fuente original.
   spark-submit --master local\[\*] 01\_load\_local.py --input "Casos\_de\_Dengue\_Departamento\_del\_Caquetá\_20251028.csv"



1. Realizar operaciones de limpieza, transformación y análisis exploratorio de datos (EDA) utilizando RDDs o DataFrames.
   spark-submit --master local\[\*] 02\_clean\_eda.py --input "Casos\_de\_Dengue\_Departamento\_del\_Caquetá\_20251028.csv"   
   --output "salida/denge"   --drop-duplicates --pk ID   --simple-impute --max-corr-cols 20 --save-csv-views



1. Visualizar los resultados procesados.
   spark-submit --master local\[\*] 03\_preview\_cleaned.py --input "salida/denge/cleaned" --rows 100



## Productor

### Crear topic

/opt/Kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic dengue\_caqueta

### Lanzar Generador

#### Requisito:

pip install kafka-python pandas python-dateutil

python3 10\_kafka\_producer\_dengue.py   
--parquet "salida/denge/cleaned"   
--bootstrap localhost:9092   
--topic dengue\_caqueta   
--rate 10 --loop

### Streaming

spark-submit   
--master local\[\*]   
--packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.3   
20\_spark\_streaming\_dengue.py   
--bootstrap localhost:9092 --topic dengue\_caqueta   
--checkpoint cp/dengue --out salida/streaming

### Dashboard

Lee en bucle el CSV "latest" que escribe 20\_spark\_streaming\_dengue.py y dibuja
un bar chart de eventos por municipio y sexo. Se actualiza cada N segundos.

#### Requisitos:

pip install pandas matplotlib

python3 30\_live\_dashboard.py --latest-dir salida/streaming/latest\_csv --interval 2

