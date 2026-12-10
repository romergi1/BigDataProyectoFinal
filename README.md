# Pipeline de Big Data para las llamadas de emergencia de la Línea 123 en Bogotá

Proyecto final del curso de Big Data (Actividad 2). Armamos un pipeline completo con PySpark que va desde la ingesta
de los archivos hasta un dashboard en Dash, pasando por un procesamiento en tres capas (Bronce, Plata y Oro, lo que se
conoce como arquitectura medallón). Además de Colab, lo probamos en Databricks Free Edition para comprobar que el
mismo código funcionaba en otro entorno.

Los datos son 87 archivos CSV mensuales de la Línea 123 – Salud, de julio de 2019 a septiembre de 2026 (unos 112 MB
sin comprimir), tomados del portal de Datos Abiertos de Bogotá. Todo el trabajo está en un solo notebook,
`Proyecto_Final_Llamadas123.ipynb`, que corre igual en Colab, en Databricks y en un equipo local.

## Arquitectura

El flujo general es este:

```
Llamadas.zip (87 CSV heterogéneos)
        │  1. Ingesta: descompresión + perfilado por archivo (separador, codificación, esquema)
        ▼
  BRONCE  (Parquet/Delta, particionado por año)   ← lectura distribuida spark.read.csv por grupos de archivos
        │  2. Limpieza, tipado, reparación de codificación, 5 joins broadcast con dimensiones, deduplicación
        ▼
  PLATA   (Parquet/Delta, particionado por año)
        │  3. Agregación
        ▼
  ORO     oro_cubo_dashboard  (fecha × localidad × tipo × prioridad × género)
          oro_resumen_mensual (año-mes × prioridad)
        │
        ├──► Dash (Colab / local): 6 gráficos con filtros de fecha, localidad y tipo de emergencia
        └──► Databricks: los mismos gráficos con Plotly + display()
```

## Estructura del repositorio

```
├── Proyecto_Final_Llamadas123.ipynb    # notebook principal (pipeline + dashboard + benchmark)
├── GUIA_DATABRICKS_PASO_A_PASO.md      # guía detallada de la prueba en Databricks
├── README.md
├── evidencias/
│   ├── databricks_ejecucion.png        # ejecución completa en Databricks
│   ├── databricks_plan_broadcast.png   # plan físico con BroadcastHashJoin
│   └── databricks_graficos.png         # capa Oro y gráficos en Databricks
├── databricks_app/                     # dashboard Dash como Databricks App (opcional)
└── resultados/                         # métricas que genera el notebook (CSV/JSON/TXT)
```

## Cómo ejecutarlo

### Opción A: Google Colab

Es la opción más completa, porque incluye el dashboard y el benchmark.

1. Entre a <https://colab.research.google.com>, vaya a Archivo > Subir notebook y cargue
   `Proyecto_Final_Llamadas123.ipynb`.
2. Suba `Llamadas.zip` a `/content` desde el panel de archivos (el ícono de carpeta de la izquierda).
3. Ejecute todo con Entorno de ejecución > Ejecutar todas.

La sección 0.1 instala lo que haga falta (`pyspark`, `dash`, `plotly`, `pyarrow`, `psutil`). El dashboard aparece
dentro del mismo notebook, en la sección 6.2, y al terminar se descarga `resultados_llamadas123.zip` con todas las
métricas.

### Opción B: Databricks Free Edition

1. En Catalog > workspace > default, cree un volumen llamado `llamadas123` (Create > Volume).
2. Suba `Llamadas.zip` con la opción Upload to this volume.
3. Importe el `.ipynb` desde Workspace > Home > ⋮ > Import.
4. Conecte el notebook a Serverless y ejecute Run all. No hay que instalar PySpark porque Databricks ya lo tiene instalado.

Usamos Free Edition porque Databricks retiró la Community Edition el 1 de enero de 2026. Free Edition solo ofrece
cómputo serverless y los datos se guardan en volúmenes de Unity Catalog.

### Opción C: equipo local

Necesita tener instalado Java 17 o superior (lo pide PySpark 4) y dejar `Llamadas.zip` en la misma carpeta del
notebook.

```bash
python -m venv .venv && source .venv/bin/activate      # en Windows: .venv\Scripts\activate
pip install pyspark dash plotly pyarrow psutil pandas jupyter
jupyter notebook Proyecto_Final_Llamadas123.ipynb
```

## Optimizaciones y por qué las hicimos

### 1. Ingesta por grupos y con esquema explícito

Los 87 archivos no vienen en el mismo formato: usan 2 separadores, 4 codificaciones y más de 20 variantes de
encabezado. Por eso primero hacemos un perfilado rápido de cada archivo, leyendo solo sus primeros 2 MB, y con eso
armamos un manifiesto. Los archivos que comparten configuración se leen juntos en una sola llamada a
`spark.read.csv(lista)`, y Spark se encarga de repartir la lectura.

El esquema lo definimos nosotros, con todas las columnas como texto. No usamos `inferSchema` porque obliga a recorrer
los datos dos veces. También activamos el modo `PERMISSIVE` con una columna para registros malformados; así, si una fila
viene dañada, queda registrada y no se pierde sin que nos demos cuenta.

### 2. Corrección de la codificación sin UDF

El lector CSV de Spark 4 solo acepta UTF-8, ISO-8859-1, UTF-16 y UTF-32. Los archivos que venían en CP850,
Windows-1252 y Mac-Roman los leemos como ISO-8859-1, que conserva los bytes tal cual, y después corregimos los
caracteres con `translate()`. Como es una función nativa que trabaja sobre columnas, no tuvimos que escribir una UDF
en Python. Así se arreglan textos como `A¤os`, que pasa a `Años`, o `ENGATIVÃ`, que pasa a `ENGATIVÁ`.

### 3. Broadcast join

Para construir la capa Plata cruzamos cerca de un millón de filas con 5 tablas pequeñas: las 20 localidades por
código, las localidades por nombre, las 4 prioridades, una tabla de código a tipo de incidente que sacamos de los
mismos datos y otra para homologar nombres. Al marcarlas con `F.broadcast()`, cada ejecutor recibe una copia de la
tabla pequeña y hace el cruce en memoria, sin tener que redistribuir la tabla grande (el famoso *shuffle*).

En el plan físico (`resultados/plan_fisico_plata.txt`) todos los cruces aparecen como `BroadcastHashJoin` y no hay
ningún `SortMergeJoin`. Pusimos el *hint* de forma explícita porque en Databricks serverless no se puede cambiar
`spark.sql.autoBroadcastJoinThreshold`. La comparación contra Sort-Merge Join está en el experimento 7.3.

### 4. Particionamiento por año

Bronce y Plata se guardan particionadas por año (`partitionBy("anio")`). Antes de escribir hacemos
`repartition("anio")` para que quede un solo archivo por partición. Si se particiona por año y mes salen 87 archivos
muy pequeños, que es el problema típico de *small files*: más metadatos y más tareas en cada consulta. Si no se
particiona, en cambio, se pierde la poda de particiones al consultar un periodo concreto. En el experimento 7.5
comparamos las tres opciones por tiempo de escritura, número de archivos, tamaño y tiempo de consulta.

### 5. Particiones de shuffle

Bajamos `spark.sql.shuffle.partitions` de 200 a 8. Con alrededor de un millón de filas, 200 tareas quedan casi
vacías y se gasta más tiempo planificándolas que procesando. Con AQE activo Spark ya junta particiones por su cuenta,
así que en el experimento 7.4 medimos cuánto se gana de verdad con el cambio.

### 6. La capa Oro como cubo para el dashboard

El dashboard no vuelve a procesar el millón de filas cada vez que alguien cambia un filtro. Lo que consulta es un cubo
ya agregado por fecha, localidad, tipo, prioridad y género, que se genera con Spark.

### 7. Portabilidad

Para que el mismo código corriera en Databricks serverless, que funciona sobre Spark Connect, usamos solo la API de
DataFrames: nada de RDD, nada de `sparkContext` en Databricks y nada de `cache()`. Para guardar de qué archivo viene
cada fila usamos `_metadata.file_path`, que es compatible con Unity Catalog, en lugar de `input_file_name()`.

### 8. Evidencias DashBoard

El table se creo sobre Databricks Apps, este es el enlace:

https://dashboard-llamadas123-7474657124718764.aws.databricksapps.com/

<img width="1867" height="847" alt="image" src="https://github.com/user-attachments/assets/55dd7424-290d-47bf-8f71-293e26c2fbf6" />




## Ejecución en Databricks

Corrimos el pipeline completo en Databricks Free Edition, con cómputo serverless y tablas Delta guardadas en un volumen
de Unity Catalog. Los conteos dieron exactamente igual que en Colab: 1.090.754 filas en Bronce, 1.076.681 en Plata y
723.175 en el cubo Oro.

Ejecución completa de los 87 archivos mensuales, con la capa Oro, el resumen por etapa y la calidad por año:


<img width="1629" height="734" alt="databricks_ejecucion png" src="https://github.com/user-attachments/assets/c4978ee4-60f0-41c3-9537-7969ddb2e37f" />


Plan físico de la capa Plata. Los 5 joins aparecen como `PhotonBroadcastHashJoin` y no hay ningún `SortMergeJoin`:

<img width="1373" height="501" alt="SALIDA_3 1" src="https://github.com/user-attachments/assets/ed9617e2-f5f9-4d71-b3f2-f6e7d8f6acd3" />

Capa Oro mostrada con `display()` y el gráfico de evolución diaria:

<img width="1431" height="762" alt="SALIDA_6 1" src="https://github.com/user-attachments/assets/0dbae86e-a29c-4502-9d36-3cea7e6a1408" />
<img width="1896" height="798" alt="image" src="https://github.com/user-attachments/assets/e527a365-cb12-4d2f-a600-960af32b744b" />


## Resultados

Estos son los tiempos y conteos que obtuvimos en las ejecuciones reales:

| Métrica | Google Colab (2 núcleos) | Databricks Free Edition (serverless) |
|---|---|---|
| Pipeline completo Bronce + Plata + Oro (87 meses) | 142,22 s | 42,51 s |
| Filas Bronce / Plata / cubo Oro | 1.090.754 / 1.076.681 / 723.175 | idénticas |
| Spark vs pandas, 87 meses | 123,54 s vs 66,93 s | 25,62 s vs 63,04 s |
| Spark vs pandas, 87 meses ×2 (2,18 M filas) | 259,06 s vs 120,83 s | 40,22 s vs 113,92 s |
| Spark con ×8 (8,73 M filas), sin errores de memoria | 1.106,90 s | 211,79 s |
| Broadcast vs Sort-Merge Join (capa Plata) | 48,24 s vs 57,59 s (−16,2 %) | 3,36 s vs 7,40 s (−54,6 %) |
| Equivalencia Spark = pandas (llamadas en el cubo Oro) | 1.076.476 = 1.076.476 | 1.076.476 = 1.076.476 |

En Colab, con solo 2 núcleos, pandas termina antes que Spark con este volumen de datos; en Databricks pasa lo
contrario. No corrimos pandas con ×4 ni ×8 porque su consumo de memoria crece con el tamaño de los datos: con ×2 ya
usaba 4.040 MB más en Colab, que tiene 12,7 GB en total.

## Problemas que encontramos al pasar a Databricks

- En serverless (Spark Connect), `toPandas()` deja las métricas del plan (`PlanMetrics`) guardadas en `pdf.attrs`, y
  eso hace que pandas falle al escribir Parquet. Lo resolvimos con una función, `a_pandas()`, que vacía `attrs`.
- El cómputo serverless no trae `plotly`, así que la primera celda del notebook es `%pip install -q plotly psutil`.

## Archivos de resultados

Al ejecutar el notebook se generan estos archivos en `resultados/`:

| Archivo | Contenido |
|---|---|
| `resumen_pipeline_<entorno>.csv` | filas y tiempo por capa (Bronce, Plata, Oro) |
| `calidad_por_anio.csv` | filas malformadas, duplicados, fechas inválidas y nulos por año |
| `benchmark_spark_vs_pandas_<entorno>.csv` | tiempo y memoria de Spark y pandas con 12, 24, 48 y 87 meses y réplicas ×2, ×4 y ×8 |
| `equivalencia_spark_pandas.json` | comprobación de que los dos motores dan el mismo total |
| `benchmark_broadcast_<entorno>.csv` | Broadcast Hash Join vs Sort-Merge Join |
| `benchmark_shuffle_partitions_<entorno>.csv` | 8 vs 200 particiones de shuffle |
| `benchmark_particionamiento_<entorno>.csv` | sin partición vs por año vs por año y mes |
| `plan_fisico_plata.txt` | plan físico de Spark con los joins broadcast |

## Limitaciones de los datos

- En 2019-12, 2020-01 y 2026-03 la prioridad viene como un código numérico (del 1 al 4) y no hay ningún diccionario
  publicado que explique cada valor. Por eso no la convertimos: queda en `null` y el valor original se guarda en
  `prioridad_original`.
- La clasificación de los tipos de incidente cambió con los años. Solo unificamos las distintas formas en que se
  escribió un mismo concepto.
- Las columnas `MES` y `CLASIFICACION FINAL` solo aparecen en julio y agosto de 2019, así que el mes lo calculamos a
  partir de la fecha.
