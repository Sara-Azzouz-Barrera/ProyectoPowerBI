import os
import unicodedata
from collections import Counter

from dotenv import load_dotenv
from pymongo import MongoClient, InsertOne


# ============================================================
# 1. CONFIGURACIÓN DE LAS CONEXIONES
# ============================================================

load_dotenv()

MONGODB_URI = os.getenv("MONGODB_URI")

if not MONGODB_URI:
    raise ValueError("No se ha encontrado MONGODB_URI en el fichero .env")

# Conexión con MongoDB Atlas
client = MongoClient(
    MONGODB_URI,
    serverSelectionTimeoutMS=10000
)

# Comprobar conexión
client.admin.command("ping")

print("Conexión con MongoDB Atlas establecida.")

# Bases de datos
db_origen = client["dataLake"]
db_destino = client["dataWarehouse"]

# Colecciones de origen
coleccion_origen = db_origen["datos_meteorologicos_XEMA"]
coleccion_estaciones_origen = db_origen["datos_meteorologicos_estaciones"]

# Colección inmobiliaria previamente preprocesada
coleccion_inmobiliaria = db_destino["datos_inmobiliarios"]

# Nombres de las colecciones temporales de destino
NOMBRE_TEMP_XEMA = "datos_meteorologicos_XEMA_temp"
NOMBRE_TEMP_ESTACIONES = "datos_meteorologicos_estaciones_temp"

# Colecciones temporales en Atlas
coleccion_xema_temp = db_destino[NOMBRE_TEMP_XEMA]
coleccion_estaciones_temp = db_destino[NOMBRE_TEMP_ESTACIONES]

TAMANO_LOTE = 1000

VARIABLES_OBJETIVO = [
    "Temperatura mitjana diària",
    "Humitat relativa mitjana diària",
    "Precipitació acumulada diària",
    "Velocitat mitjana diària del vent 10 m (esc.)"
]


# ============================================================
# 2. IDENTIFICAR LAS ESTACIONES DE MUNICIPIOS VÁLIDOS
# ============================================================

def normalizar_municipio(nombre):
    """Normaliza el nombre del municipio para facilitar su comparación."""

    if not isinstance(nombre, str):
        return None

    nombre = nombre.strip().casefold()

    nombre = unicodedata.normalize("NFD", nombre)

    return "".join(
        caracter
        for caracter in nombre
        if unicodedata.category(caracter) != "Mn"
    )


def obtener_estaciones_validas():

    print("\nIdentificando municipios y estaciones válidas...")

    # Obtener los municipios de los datos inmobiliarios limpios
    municipios_inmobiliarios = coleccion_inmobiliaria.distinct(
        "municipio",
        {
            "municipio": {
                "$type": "string",
                "$ne": ""
            }
        }
    )

    municipios_validos = {
        normalizar_municipio(municipio)
        for municipio in municipios_inmobiliarios
        if normalizar_municipio(municipio) is not None
    }

    if not municipios_validos:
        raise ValueError(
            "No se han encontrado municipios en los datos inmobiliarios limpios."
        )

    print(
        f"Municipios inmobiliarios identificados: "
        f"{len(municipios_validos)}"
    )

    # Consultar los metadatos de las estaciones meteorológicas
    cursor = coleccion_estaciones_origen.find({})

    estaciones_validas = set()
    estaciones_eliminadas = 0

    for estacion in cursor:

        municipio = normalizar_municipio(
            estacion.get("nombre_municipio")
        )

        codigo_estacion = estacion.get("codigo_estacion")

        # Conservar únicamente estaciones de municipios inmobiliarios
        if (
            municipio in municipios_validos
            and codigo_estacion is not None
        ):
            estaciones_validas.add(codigo_estacion)

        else:
            estaciones_eliminadas += 1

    print(f"Estaciones conservadas: {len(estaciones_validas)}")
    print(f"Estaciones eliminadas: {estaciones_eliminadas}")

    if not estaciones_validas:
        raise ValueError(
            "No se han encontrado estaciones en los municipios "
            "presentes en los datos inmobiliarios."
        )

    return estaciones_validas


# ============================================================
# 3. PREPARAR LAS COLECCIONES TEMPORALES
# ============================================================

def preparar_colecciones_temporales():

    print("\nPreparando colecciones temporales en Atlas...")

    # Eliminar únicamente temporales de ejecuciones anteriores
    coleccion_xema_temp.drop()
    coleccion_estaciones_temp.drop()

    print("Colecciones temporales preparadas.")


# ============================================================
# 4. PREPROCESAR LAS OBSERVACIONES METEOROLÓGICAS
# ============================================================

def preprocesar_observaciones(estaciones_validas):

    print("\nIniciando preprocesamiento de observaciones...")

    total_original = coleccion_origen.count_documents({})

    print(f"Total de observaciones originales: {total_original}")

    # Seleccionar únicamente las variables y estaciones válidas
    cursor = coleccion_origen.find(
        {
            "nombre_variable": {
                "$in": VARIABLES_OBJETIVO
            },
            "codigo_estacion": {
                "$in": list(estaciones_validas)
            }
        }
    ).batch_size(5000)

    operaciones = []
    estaciones_con_observaciones = set()
    observaciones_por_variable = Counter()
    total_seleccionados = 0

    for registro in cursor:

        nuevo_registro = registro.copy()

        codigo_estacion = nuevo_registro.get("codigo_estacion")

        if codigo_estacion is not None:
            estaciones_con_observaciones.add(codigo_estacion)

        nombre_variable = nuevo_registro.get("nombre_variable")
        observaciones_por_variable[nombre_variable] += 1

        # Eliminar el _id original para generar uno nuevo
        nuevo_registro.pop("_id", None)

        operaciones.append(InsertOne(nuevo_registro))
        total_seleccionados += 1

        if len(operaciones) >= TAMANO_LOTE:

            coleccion_xema_temp.bulk_write(
                operaciones,
                ordered=False
            )

            operaciones.clear()

        if total_seleccionados % 100000 == 0:
            print(
                f"Observaciones procesadas: {total_seleccionados}"
            )

    # Insertar el último lote pendiente
    if operaciones:
        coleccion_xema_temp.bulk_write(
            operaciones,
            ordered=False
        )

    if total_seleccionados == 0:
        raise ValueError(
            "No se han encontrado observaciones de las variables seleccionadas."
        )

    # Comprobar que se han encontrado las cuatro variables
    variables_faltantes = [
        variable
        for variable in VARIABLES_OBJETIVO
        if observaciones_por_variable[variable] == 0
    ]

    if variables_faltantes:
        raise ValueError(
            f"No se han encontrado observaciones para: {variables_faltantes}"
        )

    print("\nResumen de observaciones seleccionadas:")

    for variable, cantidad in observaciones_por_variable.items():
        print(f"- {variable}: {cantidad}")

    print(f"\nTotal de observaciones seleccionadas: {total_seleccionados}")
    print(
        f"Total de estaciones con observaciones: "
        f"{len(estaciones_con_observaciones)}"
    )

    return (
        total_original,
        total_seleccionados,
        estaciones_con_observaciones,
        observaciones_por_variable
    )


# ============================================================
# 5. COPIAR LOS METADATOS DE LAS ESTACIONES
# ============================================================

def copiar_metadatos_estaciones(estaciones_validas):

    print("\nCopiando metadatos de las estaciones...")

    cursor = coleccion_estaciones_origen.find(
        {
            "codigo_estacion": {
                "$in": list(estaciones_validas)
            }
        }
    ).batch_size(500)

    operaciones = []
    estaciones_copiadas = set()
    total_estaciones = 0

    for registro in cursor:

        nuevo_registro = registro.copy()

        codigo_estacion = nuevo_registro.get("codigo_estacion")

        if codigo_estacion is not None:
            estaciones_copiadas.add(codigo_estacion)

        # Eliminar el _id original para generar uno nuevo
        nuevo_registro.pop("_id", None)

        operaciones.append(InsertOne(nuevo_registro))
        total_estaciones += 1

        if len(operaciones) >= TAMANO_LOTE:

            coleccion_estaciones_temp.bulk_write(
                operaciones,
                ordered=False
            )

            operaciones.clear()

    if operaciones:
        coleccion_estaciones_temp.bulk_write(
            operaciones,
            ordered=False
        )

    estaciones_sin_metadatos = estaciones_validas - estaciones_copiadas

    print(f"Total de estaciones copiadas: {total_estaciones}")

    if estaciones_sin_metadatos:
        print(
            "Advertencia: no se han encontrado metadatos para "
            f"{len(estaciones_sin_metadatos)} estaciones."
        )

    return total_estaciones


# ============================================================
# 6. VALIDAR LAS COLECCIONES TEMPORALES
# ============================================================

def validar_resultados():

    print("\nValidando colecciones temporales en Atlas...")

    total_xema = coleccion_xema_temp.count_documents({})
    total_estaciones = coleccion_estaciones_temp.count_documents({})

    print(f"Observaciones meteorológicas: {total_xema}")
    print(f"Metadatos de estaciones: {total_estaciones}")

    if total_xema == 0:
        raise ValueError(
            "La colección temporal de observaciones está vacía."
        )

    if total_estaciones == 0:
        raise ValueError(
            "La colección temporal de estaciones está vacía."
        )

    print("Validación completada correctamente.")


# ============================================================
# 7. SUSTITUIR LAS COLECCIONES DEFINITIVAS EN ATLAS
# ============================================================

def sustituir_colecciones():

    print("\nSustituyendo colecciones definitivas en Atlas...")

    client.admin.command({
        "renameCollection": (
            f"dataWarehouse.{NOMBRE_TEMP_XEMA}"
        ),
        "to": "dataWarehouse.datos_meteorologicos_XEMA",
        "dropTarget": True
    })

    print("Colección de observaciones actualizada.")

    client.admin.command({
        "renameCollection": (
            f"dataWarehouse.{NOMBRE_TEMP_ESTACIONES}"
        ),
        "to": "dataWarehouse.datos_meteorologicos_estaciones",
        "dropTarget": True
    })

    print("Colección de estaciones actualizada.")


# ============================================================
# 8. EJECUCIÓN DEL PROCESO COMPLETO
# ============================================================

try:

    print("========================================")
    print(" PREPROCESAMIENTO METEOROLÓGICO")
    print("========================================")

    # Identificar estaciones de municipios inmobiliarios
    estaciones_validas = obtener_estaciones_validas()

    # Preparar las colecciones temporales
    preparar_colecciones_temporales()

    # Preprocesar observaciones de las estaciones válidas
    (
        total_original,
        total_seleccionados,
        estaciones_con_observaciones,
        observaciones_por_variable
    ) = preprocesar_observaciones(estaciones_validas)

    # Copiar los metadatos de las estaciones con observaciones
    total_estaciones = copiar_metadatos_estaciones(
        estaciones_con_observaciones
    )

    # Validar las colecciones temporales
    validar_resultados()

    # Sustituir las colecciones definitivas
    sustituir_colecciones()

    print("\n========================================")
    print(" PROCESO FINALIZADO CORRECTAMENTE")
    print("========================================")

    print(f"Observaciones originales: {total_original}")
    print(f"Observaciones seleccionadas: {total_seleccionados}")
    print(f"Estaciones válidas: {len(estaciones_validas)}")
    print(f"Estaciones con observaciones: {len(estaciones_con_observaciones)}")
    print(f"Metadatos copiados: {total_estaciones}")

except Exception as error:

    print(f"\nERROR durante el preprocesamiento: {error}")

    print(
        "Comprueba el estado de las colecciones temporales "
        "y definitivas en Atlas antes de volver a ejecutar el proceso."
    )

    raise

finally:

    client.close()

    print("\nConexión con MongoDB Atlas cerrada.")
