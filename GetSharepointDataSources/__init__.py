import os
import pandas as pd
from io import BytesIO
from datetime import date
import azure.functions as func
from openpyxl import load_workbook
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from GetSharepointDataSources.GlobalLog import GlobalLog # Comentar esta línea en debug
# from GlobalLog import GlobalLog # Comentar esta línea en prd
# from dotenv import load_dotenv # Comentar esta línea en prd

class SharepointToDataLake():
    def __init__(self):

        # Fecha actual para logs y nombramiento de archivos
        month = f"0{date.today().month}" if (len(str(date.today().month)) == 1) else date.today().month
        day = f"0{date.today().day}" if (len(str(date.today().day)) == 1) else date.today().day
        ACTUAL_DATE = f"{date.today().year}/{month}/{day}"

        # Nombre del archivo a descargar
        self.file_name = "listaFuentesOficiales.xlsx"

        # # Carga del archivo .env
        # load_dotenv() # Comentar esta línea en prd

        # Carga de variables de entorno por el ambiente de la Azure Function (comentar en debug)
        self.path = os.environ.get("BLOB_BASE_DATA_SOURCES_BELIV") + ACTUAL_DATE + "/" + self.file_name
        self.url = os.environ.get("URL_SHAREPOINT_BELIV_DATA")
        self.client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        self.client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        self.file_url = os.environ.get("DATA_SOURCES_URL_SHAREPOINT_BELIV_DATA")
        self.dl_connection = os.environ.get("STORAGE_DLBELIVDATA_CONNECTION")
        self.container = os.environ.get("CONTAINER")
        self.log = GlobalLog(self.file_name, ACTUAL_DATE, "Lif")

        # # Carga de variables de entorno por el archivo .env (comentar en prd)
        # self.path = os.getenv("BLOB_BASE_DATA_SOURCES_BELIV") + ACTUAL_DATE + "/" + self.file_name
        # self.url = os.getenv("URL_SHAREPOINT_BELIV_DATA")
        # self.client_id = os.getenv("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        # self.client_secret = os.getenv("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        # self.file_url = os.getenv("DATA_SOURCES_URL_SHAREPOINT_BELIV_DATA")
        # self.dl_connection = os.getenv("STORAGE_DLBELIVDATA_CONNECTION")
        # self.container = os.getenv("CONTAINER")
        # self.log = GlobalLog(self.file_name, ACTUAL_DATE, "Lif")

    # Función que valida que todos los valores del entorno hayan cargado correctamente
    def values_validation(self):

        # Validaciones de las propiedades que la clase debe tener
        if (not self.file_name):
            print("Error hace falta valor de propiedad file_name")
        if (not self.path):
            print("Error hace falta valor de propiedad path")
        if (not self.url):
            print("Error hace falta valor de propiedad url")
        if (not self.client_id):
            print("Error hace falta valor de propiedad client_id")
        if (not self.client_secret):
            print("Error hace falta valor de propiedad client_secret")
        if (not self.file_url):
            print("Error hace falta valor de propiedad file_url")
        if (not self.dl_connection):
            print("Error hace falta valor de propiedad dl_connection")
        if (not self.container):
            print("Error hace falta valor de propiedad container")
        if (not self.log):
            print("Error hace falta valor de propiedad log")

    # Función para realizar una conexión al Sharepoint del que obtener el archivo
    def connect_to_sharepoint(self):

        # Código para la autenticación 
        try:

            # Log de las credenciales de Sharepoint
            print("Credenciales de sharepoint")

            # Objeto de autenticación y token para el ingreso al Sharepoint
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)

            # Retorno del objeto de autenticación autorizado
            return auth

        # Manejo de errores en la autenticación, logeando el error para acceder al Sharepoint
        except Exception as e:
            print("Error credenciales de sharepoint")

    # Función para obtener el archivo en binario y retornar su data
    def get_file(self, auth):

        # Código para la obtención del archivo
        try:

            # Log de la obtención del documento
            print(f"Obtener documento {self.file_name}")

            # Instancia del cliente y obtención del archivo
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)

            # Verificación del status del request, si no es 200 no encontró el archivo
            if (data.status_code != 200):
                print(f"Error no se encontró documento {self.file_name}")
                return

            # Retorno de la data obtenida
            return data

        # Manejo de errores en la obtención del archivo, logeando el error de su obtención fallida
        except Exception as e:
            print("Error obtener documento de sharepoint")

    # Función para realizar una conexión al Blob Storage para guardar el archivo
    def connect_to_data_lake(self):

        # Código de la conexión al Blob Storage
        try:

            # Log de la conexión al Blob Storage
            print("Credenciales de Data Lake Azure")

            # Conexión y obtención del cliente de Blob Storage
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)

            # Retorno del cliente de Blob Storage
            return blob_client

        # Manejo de errores en la conexión al Blob Storage, logeando el error de autenticación
        except Exception as e:
            print("Error credenciales de data lake azure")

    # Función para guardar el archivo en el Data Lake
    def put_file(self, data, blob_client):

        # Código del almacenamiento del archivo en el Data Lake
        try:

            # Log de la carga del documento al Data Lake
            print(f"Cargar documento {self.file_name}")

            # Carga del documento con la función upload_blob
            blob_client.upload_blob(data, overwrite=True)

            # Log de la carga finalizada de forma exitosa
            print("Carga finalizada de forma exitosa")

        # Manejo de errores en la carga del archivo, logeando el error de carga al Data Lake
        except Exception as e:
            print("Error cargar documento a data lake azure")

    # Función con los pasos a ejecutar para copiar el archivo del Sharepoint al Data Lake
    def copy_file(self):

        # Llamada a values_validation para validar que todos los valores del entorno hayan cargado correctamente
        self.values_validation()

        # Autenticación para la conexión al Sharepoint
        auth = self.connect_to_sharepoint()

        # Si la autenticación fue fallida, la función finaliza
        if (not auth):
            return

        # Llamada a get_file para obtener la data del archivo del Sharepoint
        data = self.get_file(auth)

        # Si no hay data, la función finaliza
        if (not data):
            return

        # Conexión al Data Lake para la escritura del archivo
        blob_client = self.connect_to_data_lake()

        # Si la conexión al Data Lake fue fallida, la función finaliza
        if (not blob_client):
            return

        # Extraer solo la hoja "Detalle fuentes" del Excel
        try:

            # Carga del archivo Excel en un objeto de BytesIO
            excel_content = BytesIO(data.content)

            # Carga del archivo con openpyxl para acceder a los hipervínculos
            workbook = load_workbook(excel_content, data_only=True)
            sheet = workbook["Detalle fuentes"]

            # Lista para almacenar los datos, extrayendo los hipervínculos
            data = []

            sharepoint_base_url = "https://mariposacbc.sharepoint.com/"

            # Iteración sobre las filas del documento
            for row in sheet.iter_rows(min_row=7, values_only=False):

                # Lista para almacenar los datos de cada una de las filas iteradas
                row_data = []

                # Iteración sobre las columnas del documento excluyendo la primera que está vacía
                for cell in row[1:]:

                    # Obtención del link de la celda en caso tenga uno
                    if (cell.hyperlink):
                        link = cell.hyperlink.target.replace("../../../../../../../", sharepoint_base_url)
                        row_data.append(link)

                    # En cualquier otro caso se obtiene el valor de la celda
                    else:
                        row_data.append(cell.value)

                # Agregación de la fila al dataset
                data.append(row_data)

            # Creación de un DataFrame de pandas con los datos obtenidos
            columns = [cell.value for cell in sheet[6][1:]]
            df = pd.DataFrame(data, columns=columns)

            # Instancia del objeto BytesIO para escribir el output
            output = BytesIO()

            # Almacenamiento del DataFrame en memoria como un archivo Excel
            with pd.ExcelWriter(output, engine="xlsxwriter") as writer:
                df.to_excel(writer, index=False, sheet_name="Detalle fuentes")

            # Mover el puntero al inicio del stream
            output.seek(0)

            # Subir el archivo modificado al Blob Storage
            self.put_file(output.read(), blob_client)

        # Manejo de errores en la subida del archivo
        except Exception as e:
            print("Error procesando la hoja específica del archivo Excel:", str(e))

# Definición de la función main
# def main(): # Comentar esta línea en prd
def main(mytimer: func.TimerRequest) -> None: # Comentar esta línea en debug

    # Instancia de la clase que realiza el proceso de pasar del Sharepoint al Data Lake
    run_sharepoint = SharepointToDataLake()

    # Log que indica el inicio de la función de Sharepoint
    print("Inicio de Función Sharepoint")

    # Función de la instancia que copia el archivo de Sharepoint al Data Lake
    run_sharepoint.copy_file()

    # Log que indica la finalización de la función de Sharepoint
    print("Fin de Función Sharepoint")

# # Llamada a la función main (en debug)
# main() # Comentar esta línea en prd
