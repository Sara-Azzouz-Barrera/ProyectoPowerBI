import os
from collections import Counter

from dotenv import load_dotenv
from pymongo import MongoClient, InsertOne


# ============================================================
# 1. CONFIGURACIÓN DE LAS CONEXIONES
# ============================================================

load_dotenv()

MONGODB_URI = os.getenv("MONGODB_URI")
MONGODB_URI_LOCAL = os.getenv("MONGODB_URI_LOCAL")

if not MONGODB_URI:
    raise ValueError("No se ha encontrado MONGODB_URI en el fichero .env")

if not MONGODB_URI_LOCAL:
    raise ValueError("No se ha encontrado MONGODB_URI_LOCAL en el fichero .env")

# Atlas: origen de los datos.
client_origen = MongoClient(
    MONGODB_URI,
    serverSelectionTimeoutMS=10000
)

# MongoDB local: destino de los datos.
client_destino = MongoClient(
    MONGODB_URI_LOCAL,
    serverSelectionTimeoutMS=10000
)

# Comprobar ambas conexiones.
client_origen.admin.command("ping")
client_destino.admin.command("ping")

print("Conexión con MongoDB Atlas establecida.")
print("Conexión con MongoDB local establecida.")

# Bases de datos.
db_origen = client_origen["dataLake"]
db_destino = client_destino["datawarehouse"]

# Colecciones de origen.
coleccion_origen = db_origen["datos_meteorologicos_XEMA"]
coleccion_estaciones_origen = db_origen["datos_meteorologicos_estaciones"]

# Nombres de las colecciones temporales de destino.
NOMBRE_TEMP_XEMA = "datos_meteorologicos_XEMA_temp"
NOMBRE_TEMP_ESTACIONES = "datos_meteorologicos_estaciones_temp"

# Colecciones temporales locales.
coleccion_xema_temp = db_destino[NOMBRE_TEMP_XEMA]
coleccion_estaciones_temp = db_destino[NOMBRE_TEMP_ESTACIONES]

TAMANO_LOTE = 1000

VARIABLES_OBJETIVO = [
    "Temperatura mitjana diària",
    "Humitat relativa mitjana diària",
    "Amplitud tèrmica diària",
    "Precipitació acumulada diària",
    "Velocitat mitjana diària del vent 10 m (esc.)"
]


# ============================================================
# 2. PREPARAR LAS COLECCIONES TEMPORALES
# ============================================================

def preparar_colecciones_temporales():

    print("\nPreparando colecciones temporales locales...")

    # Eliminar únicamente temporales de ejecuciones anteriores.
    coleccion_xema_temp.drop()
    coleccion_estaciones_temp.drop()

    print("Colecciones temporales preparadas.")


# ============================================================
# 3. PREPROCESAR LAS OBSERVACIONES METEOROLÓGICAS
# ============================================================

def preprocesar_observaciones():

    print("\nIniciando preprocesamiento de observaciones...")

    total_original = coleccion_origen.count_documents({})

    print(f"Total de observaciones originales: {total_original}")

    # Atlas devuelve únicamente los documentos de las variables elegidas.
    cursor = coleccion_origen.find(
        {
            "nombre_variable": {
                "$in": VARIABLES_OBJETIVO
            }
        }
    ).batch_size(5000)

    operaciones = []
    estaciones_validas = set()
    observaciones_por_variable = Counter()
    total_seleccionados = 0

    for registro in cursor:

        nuevo_registro = registro.copy()

        codigo_estacion = nuevo_registro.get("codigo_estacion")

        if codigo_estacion is not None:
            estaciones_validas.add(codigo_estacion)

        nombre_variable = nuevo_registro.get("nombre_variable")
        observaciones_por_variable[nombre_variable] += 1

        # Se elimina el _id de Atlas para que MongoDB local genere uno nuevo.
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

    # Insertar el último lote, si quedan operaciones pendientes.
    if operaciones:
        coleccion_xema_temp.bulk_write(
            operaciones,
            ordered=False
        )

    if total_seleccionados == 0:
        raise ValueError(
            "No se han encontrado observaciones de las variables seleccionadas."
        )

    # Mantener la validación original: exigir las cinco variables.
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
    print(f"Total de estaciones identificadas: {len(estaciones_validas)}")

    return (
        total_original,
        total_seleccionados,
        estaciones_validas,
        observaciones_por_variable
    )


# ============================================================
# 4. COPIAR LOS METADATOS DE LAS ESTACIONES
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

        # Generar un nuevo _id en MongoDB local.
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
# 5. VALIDAR LAS COLECCIONES TEMPORALES
# ============================================================

def validar_resultados():

    print("\nValidando colecciones temporales locales...")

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
# 6. SUSTITUIR LAS COLECCIONES DEFINITIVAS LOCALES
# ============================================================

def sustituir_colecciones():

    print("\nSustituyendo colecciones definitivas locales...")

    # El comando se ejecuta en el servidor local de destino,
    # no en el cliente de Atlas.
    client_destino.admin.command({
        "renameCollection": (
            f"datawarehouse.{NOMBRE_TEMP_XEMA}"
        ),
        "to": "datawarehouse.datos_meteorologicos_XEMA",
        "dropTarget": True
    })

    print("Colección de observaciones actualizada.")

    client_destino.admin.command({
        "renameCollection": (
            f"datawarehouse.{NOMBRE_TEMP_ESTACIONES}"
        ),
        "to": "datawarehouse.datos_meteorologicos_estaciones",
        "dropTarget": True
    })

    print("Colección de estaciones actualizada.")


# ============================================================
# 7. EJECUCIÓN DEL PROCESO COMPLETO
# ============================================================

try:

    print("========================================")
    print(" PREPROCESAMIENTO METEOROLÓGICO")
    print("========================================")

    preparar_colecciones_temporales()

    (
        total_original,
        total_seleccionados,
        estaciones_validas,
        observaciones_por_variable
    ) = preprocesar_observaciones()

    total_estaciones = copiar_metadatos_estaciones(
        estaciones_validas
    )

    validar_resultados()

    sustituir_colecciones()

    print("\n========================================")
    print(" PROCESO FINALIZADO CORRECTAMENTE")
    print("========================================")

    print(f"Observaciones originales: {total_original}")
    print(f"Observaciones seleccionadas: {total_seleccionados}")
    print(f"Estaciones identificadas: {len(estaciones_validas)}")
    print(f"Metadatos copiados: {total_estaciones}")

except Exception as error:

    print(f"\nERROR durante el preprocesamiento: {error}")
    print(
        "Comprueba el estado de las colecciones temporales "
        "y definitivas locales antes de volver a ejecutar el proceso."
    )

    raise

finally:

    client_origen.close()
    client_destino.close()

    print("\nConexiones con MongoDB cerradas.")
