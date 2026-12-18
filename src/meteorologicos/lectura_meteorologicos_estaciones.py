
import os
import requests

from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne


# Configuración
URL_ESTACIONES = "https://analisi.transparenciacatalunya.cat/resource/yqwd-vj5e.json"


def obtener_estaciones():

    print("Descargando metadatos de las estaciones...")

    respuesta = requests.get(
        URL_ESTACIONES,
        params={"$limit": 50000},
        timeout=60
    )

    respuesta.raise_for_status()

    registros = respuesta.json()

    print(f"Estaciones descargadas: {len(registros)}")

    return registros


def insertar_mongodb(coleccion, registros):

    operaciones = []

    for registro in registros:

        documento = {
            "codigo_estacion": registro["codi_estacio"],
            "nombre_estacion": registro["nom_estacio"],
            "codigo_municipio": registro["codi_municipi"]
        }

        operaciones.append(
            UpdateOne(
                {"codigo_estacion": documento["codigo_estacion"]},
                {"$set": documento},
                upsert=True
            )
        )

    if not operaciones:
        print("No hay estaciones para insertar.")
        return

    resultado = coleccion.bulk_write(
        operaciones,
        ordered=False
    )

    print("\nResultado de la inserción:")
    print(f"Estaciones insertadas: {resultado.upserted_count}")
    print(f"Estaciones modificadas: {resultado.modified_count}")
    print(f"Estaciones coincidentes: {resultado.matched_count}")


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

        coleccion = db["datos_meteorologicos_estaciones"]

        coleccion.create_index(
            [("codigo_estacion", 1)],
            unique=True
        )

        registros = obtener_estaciones()

        insertar_mongodb(coleccion, registros)

    finally:
        cliente.close()


if __name__ == "__main__":
    main()
