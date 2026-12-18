
import os
import requests

from datetime import datetime, timezone
from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne


# Configuración
URL_XEMA = "https://analisi.transparenciacatalunya.cat/resource/7bvh-jvq2.json"

FECHA_INICIO = "2025-06-01T00:00:00"
FECHA_FIN = "2026-07-01T00:00:00"

TAMANO_PAGINA = 50000
TAMANO_LOTE = 1000


def obtener_datos_xema(coleccion):

    offset = 0
    total_descargados = 0
    total_insertados = 0
    total_modificados = 0

    parametros_base = {
        "$select": (
            "codi_estacio, nom_estacio, data_lectura, "
            "nom_variable, valor, unitat"
        ),
        "$where": (
            f"data_lectura >= '{FECHA_INICIO}' "
            f"AND data_lectura < '{FECHA_FIN}'"
        ),
        "$order": "id"
    }

    print("Descargando datos meteorológicos de la XEMA...")

    with requests.Session() as sesion:

        while True:

            parametros = parametros_base.copy()
            parametros["$limit"] = TAMANO_PAGINA
            parametros["$offset"] = offset

            respuesta = sesion.get(
                URL_XEMA,
                params=parametros,
                timeout=120
            )

            respuesta.raise_for_status()

            pagina = respuesta.json()

            if not pagina:
                break

            operaciones = []

            for registro in pagina:

                # Convertir la fecha a datetime
                fecha = datetime.fromisoformat(
                    registro["data_lectura"].replace("Z", "+00:00")
                )

                if fecha.tzinfo is not None:
                    fecha = fecha.astimezone(
                        timezone.utc
                    ).replace(tzinfo=None)

                documento = {
                    "fecha": fecha,
                    "codigo_estacion": registro["codi_estacio"],
                    "nombre_estacion": registro["nom_estacio"],
                    "nombre_variable": registro["nom_variable"],
                    "valor": registro["valor"],
                    "unidad": registro["unitat"]
                }

                # Clave única del registro
                clave = {
                    "fecha": documento["fecha"],
                    "codigo_estacion": documento["codigo_estacion"],
                    "nombre_estacion": documento["nombre_estacion"],
                    "nombre_variable": documento["nombre_variable"]
                }

                operaciones.append(
                    UpdateOne(
                        clave,
                        {"$set": documento},
                        upsert=True
                    )
                )

                # Insertar en lotes de 1.000 operaciones
                if len(operaciones) == TAMANO_LOTE:

                    resultado = coleccion.bulk_write(
                        operaciones,
                        ordered=False
                    )

                    total_insertados += resultado.upserted_count
                    total_modificados += resultado.modified_count

                    operaciones = []

            # Insertar las operaciones restantes
            if operaciones:

                resultado = coleccion.bulk_write(
                    operaciones,
                    ordered=False
                )

                total_insertados += resultado.upserted_count
                total_modificados += resultado.modified_count

            total_descargados += len(pagina)

            print(
                f"Registros procesados: {total_descargados:,}"
            )

            offset += TAMANO_PAGINA

    print("\nResultado del proceso:")
    print(f"Registros procesados: {total_descargados:,}")
    print(f"Registros insertados: {total_insertados:,}")
    print(f"Registros modificados: {total_modificados:,}")


def main():

    load_dotenv()

    uri = os.getenv("MONGODB_URI")

    if not uri:
        raise ValueError(
            "No se ha encontrado MONGODB_URI en el archivo .env"
        )

    cliente = MongoClient(uri)

    try:

        db = cliente["dataLake"]

        coleccion = db["datos_meteorologicos_XEMA"]

        # Crear índice único compuesto
        coleccion.create_index(
            [
                ("fecha", 1),
                ("codigo_estacion", 1),
                ("nombre_estacion", 1),
                ("nombre_variable", 1)
            ],
            unique=True
        )

        obtener_datos_xema(coleccion)

    finally:
        cliente.close()


if __name__ == "__main__":
    main()
