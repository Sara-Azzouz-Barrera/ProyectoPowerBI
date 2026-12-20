import os
import math
from collections import defaultdict

from dotenv import load_dotenv
from pymongo import MongoClient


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

try:
    # Comprobar ambas conexiones.
    client_origen.admin.command("ping")
    client_destino.admin.command("ping")

    print("Conexión con MongoDB Atlas establecida.")
    print("Conexión con MongoDB local establecida.")

    db_origen = client_origen["dataLake"]
    db_destino = client_destino["datawarehouse"]

    coleccion_origen = db_origen["datos_inmobiliarios"]
    coleccion_destino = db_destino["datos_inmobiliarios"]
    coleccion_temporal = db_destino["datos_inmobiliarios_temp"]

    # ========================================================
    # 2. PARÁMETROS DEL PREPROCESAMIENTO
    # ========================================================

    PERIODOS_VALIDOS = {
        2025: [3, 4],
        2026: [1, 2]
    }

    CAMPOS_IMPUTACION = [
        "superficie_media_m2_construidos",
        "precio_total_miles_euros",
        "precio_medio_m2_construidos"
    ]

    TAMANO_LOTE = 1000

    # ========================================================
    # 3. FUNCIONES AUXILIARES
    # ========================================================

    def es_valor_valido(valor):
        """Comprueba que el valor sea numérico, finito y mayor que cero."""
        if isinstance(valor, bool):
            return False

        if not isinstance(valor, (int, float)):
            return False

        return math.isfinite(float(valor)) and valor > 0

    def pertenece_al_periodo(registro):
        """Comprueba si el registro pertenece al periodo de análisis."""
        anio = registro.get("anio")
        trimestre = registro.get("trimestre")

        return (
            anio in PERIODOS_VALIDOS
            and trimestre in PERIODOS_VALIDOS[anio]
        )

    def trimestre_a_indice(anio, trimestre):
        """Convierte año y trimestre en un índice temporal."""
        return anio * 4 + trimestre

    # ========================================================
    # 4. BÚSQUEDA DE REFERENCIAS PARA LA IMPUTACIÓN
    # ========================================================

    def buscar_referencia(grupo, registro, campo):
        """
        Busca el registro válido más cercano temporalmente.
        En caso de empate, prioriza el trimestre anterior.
        """
        indice_actual = trimestre_a_indice(
            registro["anio"],
            registro["trimestre"]
        )

        candidatos = []

        for referencia in grupo:

            # No utilizar el propio registro.
            if referencia["_id"] == registro["_id"]:
                continue

            # La referencia debe tener compraventas válidas.
            if not es_valor_valido(
                referencia.get("numero_compraventas")
            ):
                continue

            # El campo que se quiere imputar debe ser válido.
            if not es_valor_valido(referencia.get(campo)):
                continue

            indice_referencia = trimestre_a_indice(
                referencia["anio"],
                referencia["trimestre"]
            )

            diferencia = indice_referencia - indice_actual

            # No utilizar registros del mismo trimestre.
            if diferencia == 0:
                continue

            candidatos.append((
                abs(diferencia),
                diferencia > 0,
                referencia
            ))

        if not candidatos:
            return None

        # Menor distancia temporal; en empate, trimestre anterior.
        candidatos.sort(key=lambda x: (x[0], x[1]))

        return candidatos[0][2]

    # ========================================================
    # 5. LECTURA DE LOS DATOS ORIGINALES
    # ========================================================

    print("\nLeyendo los datos inmobiliarios de Atlas...")

    registros_origen = list(coleccion_origen.find({}))
    total_origen = len(registros_origen)

    print(f"Registros originales: {total_origen}")

    # ========================================================
    # 6. FILTRADO TEMPORAL
    # ========================================================

    registros_periodo = [
        registro
        for registro in registros_origen
        if pertenece_al_periodo(registro)
    ]

    eliminados_periodo = total_origen - len(registros_periodo)

    print(f"Registros del periodo seleccionado: {len(registros_periodo)}")
    print(f"Registros fuera del periodo: {eliminados_periodo}")

    # ========================================================
    # 7. ELIMINACIÓN DE REGISTROS SIN COMPRAVENTAS
    # ========================================================

    registros_validos = [
        registro
        for registro in registros_periodo
        if es_valor_valido(registro.get("numero_compraventas"))
    ]

    eliminados_sin_compraventas = (
        len(registros_periodo) - len(registros_validos)
    )

    print(
        "Registros eliminados por no tener compraventas válidas: "
        f"{eliminados_sin_compraventas}"
    )

    # ========================================================
    # 8. AGRUPACIÓN HISTÓRICA POR MUNICIPIO Y TIPO DE VIVIENDA
    # ========================================================

    # Se utilizan todos los registros de Atlas como posibles
    # referencias, no solamente los trimestres del análisis.
    grupos = defaultdict(list)

    for registro in registros_origen:

        if not es_valor_valido(
            registro.get("numero_compraventas")
        ):
            continue

        clave = (
            registro["codigo_municipio"],
            registro["tipo_vivienda"]
        )

        grupos[clave].append(registro)

    # ========================================================
    # 9. IMPUTACIÓN DE LOS CAMPOS ECONÓMICOS
    # ========================================================

    registros_finales = []

    registros_que_requieren_imputacion = 0
    registros_imputados = 0
    campos_imputados = 0
    eliminados_sin_referencia = 0

    for registro in registros_validos:

        clave = (
            registro["codigo_municipio"],
            registro["tipo_vivienda"]
        )

        grupo = grupos[clave]
        resultado = registro.copy()

        campos_pendientes = [
            campo
            for campo in CAMPOS_IMPUTACION
            if not es_valor_valido(resultado.get(campo))
        ]

        if not campos_pendientes:
            registros_finales.append(resultado)
            continue

        registros_que_requieren_imputacion += 1

        registro_imputado = False
        sin_referencia = False

        # Cada campo se imputa de forma independiente.
        for campo in campos_pendientes:

            referencia = buscar_referencia(
                grupo,
                registro,
                campo
            )

            if referencia is not None:
                resultado[campo] = referencia[campo]
                registro_imputado = True
                campos_imputados += 1
            else:
                sin_referencia = True
                break

        # Si no se puede imputar alguno de los campos pendientes,
        # se descarta el registro completo.
        if sin_referencia:
            eliminados_sin_referencia += 1
            continue

        if registro_imputado:
            registros_imputados += 1

        # El número de compraventas original se mantiene.
        registros_finales.append(resultado)

    # ========================================================
    # 10. RESULTADOS DEL PREPROCESAMIENTO
    # ========================================================

    print("\n========== RESULTADOS DEL PREPROCESAMIENTO ==========")

    print(f"Registros originales: {total_origen}")
    print(f"Registros fuera del periodo: {eliminados_periodo}")

    print(
        "Registros eliminados por compraventas inválidas: "
        f"{eliminados_sin_compraventas}"
    )

    print(
        "Registros que requerían imputación: "
        f"{registros_que_requieren_imputacion}"
    )

    print(f"Registros imputados correctamente: {registros_imputados}")
    print(f"Campos imputados: {campos_imputados}")

    print(
        "Registros eliminados por falta de referencia: "
        f"{eliminados_sin_referencia}"
    )

    print(f"Registros finales: {len(registros_finales)}")

    # ========================================================
    # 11. GUARDADO EN DATAWAREHOUSE LOCAL
    # ========================================================

    if not registros_finales:
        raise ValueError(
            "El preprocesamiento no ha generado registros. "
            "No se ha modificado la colección definitiva."
        )

    print("\nGuardando los datos en MongoDB local...")

    # Eliminar una posible colección temporal de una ejecución anterior.
    coleccion_temporal.drop()

    # Insertar los documentos por lotes.
    for inicio in range(0, len(registros_finales), TAMANO_LOTE):

        lote = registros_finales[inicio:inicio + TAMANO_LOTE]

        coleccion_temporal.insert_many(
            lote,
            ordered=False
        )

        print(
            f"Registros guardados: "
            f"{min(inicio + len(lote), len(registros_finales))}"
            f"/{len(registros_finales)}"
        )

    # Comprobar que la colección temporal contiene todos los registros.
    total_temporal = coleccion_temporal.count_documents({})

    if total_temporal != len(registros_finales):
        raise ValueError(
            "El número de registros guardados no coincide "
            "con el número de registros procesados."
        )

    # Publicar los datos: sustituir la colección definitiva local.
    coleccion_temporal.rename(
        "datos_inmobiliarios",
        dropTarget=True
    )

    print(
        "\nPreprocesamiento finalizado correctamente. "
        f"Se han guardado {total_temporal} registros "
        "en datawarehouse.datos_inmobiliarios (MongoDB local)."
    )

except Exception as error:
    print(f"\nError durante el preprocesamiento: {error}")
    raise

finally:
    client_origen.close()
    client_destino.close()
    print("\nConexiones con MongoDB cerradas.")
