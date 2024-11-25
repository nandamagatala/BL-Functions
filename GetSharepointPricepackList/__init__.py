import os
import sys
from datetime import date
import azure.functions as func
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from GetSharepointLif.GlobalLog import GlobalLog # Comentar esta línea en debug
# from GlobalLog import GlobalLog # Comentar esta línea en prd
# from dotenv import load_dotenv # Comentar esta línea en prd

class SharepointToDataLake():
    def __init__(self):

        # Fecha actual para logs y nombramiento de archivos
        month = f"0{date.today().month}" if (len(str(date.today().month)) == 1) else date.today().month
        day = f"0{date.today().day}" if (len(str(date.today().day)) == 1) else date.today().day
        ACTUAL_DATE = f"{date.today().year}/{month}/{day}"

        # Nombre del archivo a descargar
        self.file_name = "PricepackGuatemala Julio2024.xlsx"

        # # Carga del archivo .env
        # load_dotenv() # Comentar esta línea en prd

        # Carga de variables de entorno por el ambiente de la Azure Function (comentar en debug)
        self.path = os.environ.get("BLOB_BASE_PRICEPACK_LIST") + ACTUAL_DATE + "/" + self.file_name
        self.url = os.environ.get("URL_SHAREPOINT_BELIV_DATA")
        self.client_id = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        self.client_secret = os.environ.get("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        self.file_url = os.environ.get("PRICEPACK_LIST_URL_SHAREPOINT_BELIV_DATA")
        self.dl_connection = os.environ.get("STORAGE_DLBELIVDATA_CONNECTION")
        self.container = os.environ.get("CONTAINER")
        self.log = GlobalLog(self.file_name, ACTUAL_DATE, "Pricepack List")

        # # Carga de variables de entorno por el archivo .env (comentar en prd)
        # self.path = os.getenv("BLOB_BASE_PRICEPACK_LIST") + ACTUAL_DATE + "/" + self.file_name
        # self.url = os.getenv("URL_SHAREPOINT_BELIV_DATA")
        # self.client_id = os.getenv("SHAREPOINT_BELIV_DATA_CLIENT_ID")
        # self.client_secret = os.getenv("SHAREPOINT_BELIV_DATA_CLIENT_SECRET")
        # self.file_url = os.getenv("PRICEPACK_LIST_URL_SHAREPOINT_BELIV_DATA")
        # self.dl_connection = os.getenv("STORAGE_DLBELIVDATA_CONNECTION")
        # self.container = os.getenv("CONTAINER")
        # self.log = GlobalLog(self.file_name, ACTUAL_DATE, "Pricepack List")

    # Función que valida que todos los valores del entorno hayan cargado correctamente
    def values_validation(self):

        # Validaciones de las propiedades que la clase debe tener
        if (not self.file_name):
            self.log.error("Error hace falta valor de propiedad file_name", exit=False)
        if (not self.path):
            self.log.error("Error hace falta valor de propiedad path", exit=False)
        if (not self.url):
            self.log.error("Error hace falta valor de propiedad url", exit=False)
        if (not self.client_id):
            self.log.error("Error hace falta valor de propiedad client_id", exit=False)
        if (not self.client_secret):
            self.log.error("Error hace falta valor de propiedad client_secret", exit=False)
        if (not self.file_url):
            self.log.error("Error hace falta valor de propiedad file_url", exit=False)
        if (not self.dl_connection):
            self.log.error("Error hace falta valor de propiedad dl_connection", exit=False)
        if (not self.container):
            self.log.error("Error hace falta valor de propiedad container", exit=False)
        if (not self.log):
            self.log.error("Error hace falta valor de propiedad log", exit=False)

    # Función para realizar una conexión al Sharepoint del que obtener el archivo
    def connect_to_sharepoint(self):

        # Código para la autenticación 
        try:

            # Log de las credenciales de Sharepoint
            self.log.info("Credenciales de sharepoint")

            # Objeto de autenticación y token para el ingreso al Sharepoint
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)

            # Retorno del objeto de autenticación autorizado
            return auth

        # Manejo de errores en la autenticación, logeando el error para acceder al Sharepoint
        except Exception as e:
            self.log.error("Error credenciales de sharepoint", optExcInfo=sys.exc_info())

    # Función para obtener el archivo en binario y retornar su data
    def get_file(self, auth):

        # Código para la obtención del archivo
        try:

            # Log de la obtención del documento
            self.log.info(f"Obtener documento {self.file_name}")

            # Instancia del cliente y obtención del archivo
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)

            # Verificación del status del request, si no es 200 no encontró el archivo
            if (data.status_code != 200):
                self.log.error(f"Error no se encontró documento {self.file_name}")
                return

            # Retorno de la data obtenida
            return data

        # Manejo de errores en la obtención del archivo, logeando el error de su obtención fallida
        except Exception as e:
            self.log.error("Error obtener documento de sharepoint", optExcInfo=sys.exc_info())

    # Función para realizar una conexión al Blob Storage para guardar el archivo
    def connect_to_data_lake(self):

        # Código de la conexión al Blob Storage
        try:

            # Log de la conexión al Blob Storage
            self.log.info("Credenciales de Data Lake Azure")

            # Conexión y obtención del cliente de Blob Storage
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)

            # Retorno del cliente de Blob Storage
            return blob_client

        # Manejo de errores en la conexión al Blob Storage, logeando el error de autenticación
        except Exception as e:
            self.log.error("Error credenciales de data lake azure", optExcInfo=sys.exc_info())

    # Función para guardar el archivo en el Data Lake
    def put_file(self, data, blob_client):

        # Código del almacenamiento del archivo en el Data Lake
        try:

            # Log de la carga del documento al Data Lake
            self.log.info(f"Cargar documento {self.file_name}")

            # Carga del documento con la función upload_blob
            blob_client.upload_blob(data.content, overwrite=True)

            # Log de la carga finalizada de forma exitosa
            self.log.info("Carga finalizada de forma exitosa")

        # Manejo de errores en la carga del archivo, logeando el error de carga al Data Lake
        except Exception as e:
            self.log.error("Error cargar documento a data lake azure", optExcInfo=sys.exc_info())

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

        # Llamada a put_file para guardar el archivo en el Data Lake
        self.put_file(data, blob_client)

# Definición de la función main
# def main(): # Comentar esta línea en prd
def main(mytimer: func.TimerRequest) -> None: # Comentar esta línea en debug

    # Instancia de la clase que realiza el proceso de pasar del Sharepoint al Data Lake
    run_sharepoint = SharepointToDataLake()

    # Log que indica el inicio de la función de Sharepoint
    run_sharepoint.log.info("Inicio de Función Sharepoint", ignore=False)

    # Función de la instancia que copia el archivo de Sharepoint al Data Lake
    run_sharepoint.copy_file()

    # Log que indica la finalización de la función de Sharepoint
    run_sharepoint.log.info("Fin de Función Sharepoint", ignore=False)

# # Llamada a la función main (en debug)
# main() # Comentar esta línea en prd
