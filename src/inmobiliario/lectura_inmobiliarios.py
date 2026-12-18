
import re
import os

from pathlib import Path
from openpyxl import load_workbook
from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv


# Configuración
CARPETA_EXCEL = Path("data/raw/inmobiliario")


def obtener_periodo(nombre_hoja):
    """
    Obtiene el año y el trimestre del nombre de la hoja.
    Ejemplos: 1t13, 2T19, 3t2020, 4T2025.
    """

    coincidencia = re.fullmatch(
        r"([1-4])[tT](\d{2}|\d{4})",
        nombre_hoja.strip()
    )

    if not coincidencia:
        return None

    trimestre = int(coincidencia.group(1))
    anio = int(coincidencia.group(2))

    if anio < 100:
        anio += 2000

    return anio, trimestre


def detectar_columnas(hoja):
    """
    Busca la celda 'Codi'.
    Las demás columnas se obtienen mediante posiciones relativas.
    """

    columna_inicio = None

    for fila in hoja.iter_rows():
        for celda in fila:

            if isinstance(celda.value, str):
                if celda.value.strip().lower() == "codi":
                    columna_inicio = celda.column - 1
                    fila_encabezado = celda.row - 1
                    break

        if columna_inicio is not None:
            break

    if columna_inicio is None:
        return None, None

    columnas = {
        "codigo_municipio": columna_inicio,
        "municipio": columna_inicio + 1,

        "compraventas_nuevas": columna_inicio + 2,
        "compraventas_usadas": columna_inicio + 4,

        "superficie_nuevas": columna_inicio + 7,
        "superficie_usadas": columna_inicio + 9,

        "precio_total_nuevas": columna_inicio + 12,
        "precio_total_usadas": columna_inicio + 13,

        "precio_m2_nuevas": columna_inicio + 16,
        "precio_m2_usadas": columna_inicio + 17,
    }

    return columnas, fila_encabezado


def leer_hoja(hoja, anio, trimestre, nombre_hoja):
    """
    Extrae los datos de una hoja trimestral.
    Genera registros independientes para viviendas
    nuevas y usadas.
    """

    columnas, fila_encabezado = detectar_columnas(hoja)

    if columnas is None:
        print(f"No se encontró la columna Codi en {nombre_hoja}")
        return []

    registros = []

    for fila in hoja.iter_rows(min_row=fila_encabezado + 2):

        codigo = fila[columnas["codigo_municipio"]].value
        municipio = fila[columnas["municipio"]].value

        if codigo is None or municipio is None:
            continue

        # Registro de viviendas nuevas
        registro_nuevas = {
            "codigo_municipio": codigo,
            "municipio": municipio,
            "anio": anio,
            "trimestre": trimestre,
            "tipo_vivienda": "nueva",

            "numero_compraventas":
                fila[columnas["compraventas_nuevas"]].value,

            "superficie_media_m2_construidos":
                fila[columnas["superficie_nuevas"]].value,

            "precio_total_miles_euros":
                fila[columnas["precio_total_nuevas"]].value,

            "precio_medio_m2_construidos":
                fila[columnas["precio_m2_nuevas"]].value
        }

        # Registro de viviendas usadas
        registro_usadas = {
            "codigo_municipio": codigo,
            "municipio": municipio,
            "anio": anio,
            "trimestre": trimestre,
            "tipo_vivienda": "usada",

            "numero_compraventas":
                fila[columnas["compraventas_usadas"]].value,

            "superficie_media_m2_construidos":
                fila[columnas["superficie_usadas"]].value,

            "precio_total_miles_euros":
                fila[columnas["precio_total_usadas"]].value,

            "precio_medio_m2_construidos":
                fila[columnas["precio_m2_usadas"]].value
        }

        registros.append(registro_nuevas)
        registros.append(registro_usadas)

    return registros


def procesar_archivo(ruta_excel):
    """
    Procesa un archivo XLSX y extrae los registros
    de todas sus hojas trimestrales.
    """

    print(f"\nProcesando archivo: {ruta_excel.name}")

    libro = load_workbook(
        ruta_excel,
        data_only=True,
        read_only=True
    )

    registros = []

    try:
        for nombre_hoja in libro.sheetnames:

            periodo = obtener_periodo(nombre_hoja)

            if periodo is None:
                continue

            anio, trimestre = periodo
            hoja = libro[nombre_hoja]

            datos = leer_hoja(
                hoja, anio, trimestre, nombre_hoja
            )

            registros.extend(datos)

            print(
                f"  Hoja {nombre_hoja}: "
                f"{len(datos)} registros extraídos"
            )

    finally:
        libro.close()

    return registros


def insertar_mongodb(coleccion, registros):
    """
    Inserta nuevos registros y actualiza los existentes
    mediante una clave compuesta.
    """

    operaciones = []

    for registro in registros:

        clave = {
            "codigo_municipio": registro["codigo_municipio"],
            "anio": registro["anio"],
            "trimestre": registro["trimestre"],
            "tipo_vivienda": registro["tipo_vivienda"]
        }

        operaciones.append(
            UpdateOne(
                clave,
                {"$set": registro},
                upsert=True
            )
        )

    if not operaciones:
        print("No hay registros para insertar.")
        return

    resultado = coleccion.bulk_write(
        operaciones,
        ordered=False
    )

    print("\nResultado de la inserción:")
    print(f"Registros insertados: {resultado.upserted_count}")
    print(f"Registros modificados: {resultado.modified_count}")
    print(f"Registros coincidentes: {resultado.matched_count}")


def main():

    load_dotenv()

    uri = os.getenv("MONGODB_URI")

    if not uri:
        raise ValueError("No se ha encontrado MONGODB_URI en el archivo .env")

    cliente = MongoClient(uri)

    try:
        cliente.admin.command("ping")
        print("Conexión establecida con MongoDB Atlas.")

        db = cliente["dataLake"]
        coleccion = db["datos_inmobiliarios"]

        # Crear índice único compuesto
        coleccion.create_index(
            [
                ("codigo_municipio", 1),
                ("anio", 1),
                ("trimestre", 1),
                ("tipo_vivienda", 1)
            ],
            unique=True
        )

        # Buscar únicamente archivos XLSX
        if not CARPETA_EXCEL.exists():
            print("No se encuentra la carpeta de archivos Excel.")
            return

        archivos_excel = sorted(
            archivo
            for archivo in CARPETA_EXCEL.iterdir()
            if archivo.suffix.lower() == ".xlsx"
            and not archivo.name.startswith("~$")
        )

        if not archivos_excel:
            print("No se han encontrado archivos XLSX.")
            return

        registros = []

        for archivo in archivos_excel:
            datos = procesar_archivo(archivo)
            registros.extend(datos)

        print(f"\nTotal de registros extraídos: {len(registros)}")

        if registros:
            insertar_mongodb(coleccion, registros)

        print("\nProceso finalizado correctamente.")

    finally:
        cliente.close()


if __name__ == "__main__":
    main()
