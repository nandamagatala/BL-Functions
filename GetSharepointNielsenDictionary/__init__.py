import os
import sys
import io
import pandas as pd
import azure.functions as func
from requests.models import Response
from datetime import datetime
from azure.storage.blob import BlobServiceClient, BlobClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from GetSharepointNielsenDictionary.GlobalLog import GlobalLog

class SharepointToDataLake():
    def __init__(self):
        self.actual_date = datetime.today().strftime('%Y/%m/%d')

        self.path = os.environ.get('BLOB_BASE_NIELSEN_DICTIONARY_BELIV')
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_url = os.environ.get('NIELSEN_DICTIONARY_URL_SHAREPOINT_BELIV_DATA')
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog("Diccionarios Nielsen", self.actual_date, 'Nielsen Dictionary')

    def valuesValidation(self):
        for attr, value in vars(self).items():
            if value == None:
                self.log.error(
                    f'Error hace falta valor de propiedad {attr}', exit=False)

    def connectSharepoint(self):
        try:
            self.log.info('Credenciales de sharepoint')
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            self.log.error('Error credenciales de sharepoint', optExcInfo=sys.exc_info())

    def getFiles(self, auth, list_file_names) -> Response:
        try:
            self.log.info(f'Obtener los documentos de {self.file_url}')
            data_files= []
            for file in list_file_names:
                client = ClientContext(self.url, auth)
                print("     file:", self.file_url+file)
                data = File.open_binary(client, self.file_url + file)
                client.execute_query()
                data_files.append(data)
                if data.status_code != 200:
                    self.log.error(f'Error no se encontró documento {self.file_url}')
            return data_files
        except Exception as e:
            self.log.error('Error obtener documento de sharepoint', optExcInfo=sys.exc_info())

    def connectDataLake(self, file_name: str) -> BlobClient:
        try:
            self.log.info('Credenciales de Data Lake Azure')
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path + file_name)
            return blob_client
        except Exception as e:
            self.log.error('Error credenciales de data lake azure', optExcInfo=sys.exc_info())
    
    def putFile(self, data: Response, blob_client: BlobClient, file_name: str):
        try:
            self.log.info(f'Cargar documento {file_name}')
            blob_client.upload_blob(data, overwrite=True)
            self.log.info('Carga finalizada de forma exitosa')
        except Exception as e:
            self.log.error('Error cargar documento a data lake azure', optExcInfo=sys.exc_info())

    def listFiles(self, auth) -> list:
        try:
            self.log.info('Listar documentos de sharepoint')
            client = ClientContext(self.url, auth)
            list_files = client.web.get_folder_by_server_relative_url(self.file_url).files
            client.load(list_files)
            client.execute_query()
            list_file_names = []
            for file in list_files:
                list_file_names.append(file.properties["Name"])
            return list_file_names
        except Exception as e:
            self.log.error('Error listar documentos de sharepoint', optExcInfo=sys.exc_info())

    def copyFile(self):
        self.valuesValidation()
        auth = self.connectSharepoint()
        if not auth:
            return

        # list files in url
        list_file_names = self.listFiles(auth)
        print("list_file_names", list_file_names)
        data_files = self.getFiles(auth, list_file_names)
        if not data_files or len(data_files) == 0:
            return

        # Recorrer archivos data con un indice para poder obtener el nombre del archivo y la información del archivo
        for i in range(len(data_files)):
            file_name = f'{self.actual_date}/{list_file_names[i]}'
            print("Cargando archivo:", self.path+file_name)
            blob_client = self.connectDataLake(file_name)
            if not blob_client:
                return
            self.putFile(data_files[i].content, blob_client, list_file_names[i])

def main(mytimer: func.TimerRequest) -> None:
    runSharepoint = SharepointToDataLake()
    runSharepoint.log.info(f'Inicio de Función Sharepoint para diccionarios Nielsen', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info(f'Fin de Función Sharepoint para diccionarios Nielsen', ignore=False)