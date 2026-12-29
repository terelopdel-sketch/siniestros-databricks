# Siniestros de coche: pipeline con PySpark y Databricks

Pipeline que carga, limpia y resume 678.013 pólizas de seguro de coche para responder a una pregunta: **¿qué perfiles tienen más siniestros y cuánto cuestan?**

![Pipeline en Databricks](img/pipeline.png)

## Por qué este proyecto

Fui agente de seguros durante 12 años, en una zona rural y con la mayoría de clientes mayores de 35 años. Desde la central me decían que mi siniestralidad era más baja que la media, y en mi último año vi cómo subía mucho el precio de las pólizas de los menores de 25. Quise ver qué dicen los datos.

En este conjunto de datos francés, los jóvenes tienen mucho más riesgo y la zona rural es la que tiene menos siniestros. No explica la subida de precios que viví, pero sí muestra por qué los jóvenes pagan más.

## Tecnologías

Databricks Free Edition, PySpark, Spark SQL, Delta Lake, Databricks Jobs, Python (pandas, SciPy, statsmodels).

## Cómo funciona

| Capa | Notebook | Qué hace |
|---|---|---|
| Bronze | `01_bronze` | Carga los CSV sin modificarlos y añade la fecha de carga |
| Silver | `02_silver` | Convierte tipos, revisa la calidad y une pólizas con importes |
| Gold | `03_gold` | Calcula frecuencia, coste medio y prima pura por grupo |

Un Job ejecuta los tres notebooks en orden. Si uno falla, los siguientes no se ejecutan.

## Resultados

- **Frecuencia:** siniestros por año en vigor.
- **Coste medio:** importe medio de cada siniestro.
- **Prima pura:** coste medio de siniestros por póliza y año.

### Por edad del conductor

| Edad | Frecuencia | Coste medio | Prima pura |
|---|---|---|---|
| 18-20 | 0,239 | 2.900 € | 692 € |
| 21-25 | 0,131 | 1.969 € | 258 € |
| 26-35 | 0,075 | 1.879 € | 140 € |
| 36-50 | 0,073 | 1.759 € | 129 € |
| 51-65 | 0,067 | 1.777 € | 120 € |
| 66 o más | 0,059 | 2.111 € | 125 € |

La prima pura de 18 a 20 años es casi 6 veces la de 51 a 65.

### Por zona

Las letras de zona vienen en el dataset original y van de menor a mayor densidad de población. Los rangos son los valores mínimo y máximo observados en los datos para cada letra.

| Zona | Habitantes por km² | Frecuencia | Coste medio | Prima pura |
|---|---|---|---|---|
| A (rural) | 1 - 50 | 0,054 | 1.991 € | 108 € |
| B | 50 - 100 | 0,061 | 1.807 € | 111 € |
| C | 100 - 500 | 0,068 | 1.782 € | 121 € |
| D | 500 - 1.993 | 0,083 | 1.900 € | 158 € |
| E | 2.001 - 9.850 | 0,096 | 1.917 € | 184 € |
| F (centro urbano) | 10.008 - 27.000 | 0,095 | 1.505 € | 143 € |

La zona rural tiene la prima pura más baja. La más alta es la E, y no el centro urbano, donde los siniestros son de menor importe.

### Edad y zona juntas

Las dos influyen por separado (regresión de Poisson, p < 0,001). No hay indicios de que el efecto de la zona cambie con la edad (p = 0,46).

## Decisiones sobre los datos

| Problema | Decisión |
|---|---|
| Recuento de siniestros no fiable en las pólizas con IDpol de 24500 o menos | Contar solo los siniestros con importe |
| 1.224 pólizas con más de un año en vigor | Limitarlas a 1 año |
| 195 importes sin póliza | Excluirlos |
| 7 pólizas con más de 4 siniestros en menos de medio año | Separarlas en una tabla de cuarentena |
| Un siniestro de más de 4 millones de euros | Limitar cada siniestro a 100.000 € al comparar grupos |

### Por qué

- **Contar solo los siniestros con importe.** En ese bloque hay 9.675 siniestros y solo 302 importes, mientras que en el resto las dos cifras casi coinciden. Contarlos todos inflaba la frecuencia. Antes de corregirlo, los coches nuevos parecían los más caros, y era un efecto de este error.
- **Limitar las pólizas a 1 año.** `Exposure` mide el tiempo en vigor como parte de un año, y según la descripción del dataset las pólizas se observaron en su mayoría durante un año. Traté los valores superiores a 1 (hasta 2,01) como errores de registro. Una duración inflada hace que el riesgo parezca menor de lo que es. Afecta al 0,2 % de las pólizas.
- **Excluir los importes sin póliza.** Sin la póliza no se conocen la edad, la zona ni el coche, así que no se pueden asignar a ningún grupo. Son el 0,7 % de los importes.
- **Separar 7 pólizas en cuarentena.** Tienen entre 5 y 16 siniestros en menos de medio año, y sus datos son casi iguales: conductor de 52 o 53 años, coche de 12 o 13 y bonus 50. Parece un error o un mismo caso repetido. No las borré: están en una tabla aparte para poder revisarlas.
- **Limitar cada siniestro a 100.000 €.** Un solo siniestro supone cerca del 7 % de todo el coste, y haría parecer muy caro al grupo en el que cae. El 99 % de los siniestros no pasa de unos 16.400 €, así que el límite afecta a muy pocos. El coste real se conserva en la tabla silver.

La duración máxima de 1 año, la regla de la cuarentena y el límite de 100.000 € son criterios míos: con otros, los resultados podrían cambiar algo.

## Limitaciones

- El grupo de 18-20 años es pequeño (6.816 pólizas), así que su coste medio es menos estable.
- Las diferencias muestran relación, no causa.
- Con este volumen bastaría pandas. Usé Spark para aprender la herramienta.

## Cómo reproducirlo

1. Descarga los dos CSV de la fuente indicada abajo.
2. En Databricks, ejecuta la primera celda de `01_bronze` y sube los CSV al volumen `workspace.siniestros.datos_crudos`.
3. Ejecuta `01_bronze`, `02_silver` y `03_gold` en ese orden.

## Datos

[freMTPL2 - French Motor TPL Insurance Claims Data](https://www.kaggle.com/datasets/karansarpal/fremtpl2-french-motor-tpl-insurance-claims), publicado en Kaggle por Karan Sarpal (licencia GPL 2). Los datos proceden del paquete de R CASdatasets. Los CSV originales no se incluyen en este repositorio.

## Autora

María Teresa López Delgado · [LinkedIn](https://www.linkedin.com/in/mariateresa-lopez-delgado)