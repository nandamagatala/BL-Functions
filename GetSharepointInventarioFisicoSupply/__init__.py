from datetime import date
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from azure.storage.blob import BlobServiceClient
from .GlobalLog import GlobalLog

import os
import sys
import azure.functions as func


class SharepointToDataLake():
    def __init__(self, filename, blob_base, sharepoint_url):
        ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)
       
        self.file_name = filename
        self.path = blob_base + ACTUAL_DATE + "/" + self.file_name
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_url = sharepoint_url
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog(self.file_name, ACTUAL_DATE, 'Daily Sales')

    def valuesValidation(self):
        if not self.file_name:
            self.log.error('Error hace falta valor de propiedad file_name', exit=False)
        if not self.path:
            self.log.error('Error hace falta valor de propiedad path', exit=False)
        if not self.url:
            self.log.error('Error hace falta valor de propiedad url', exit=False)
        if not self.client_id:
            self.log.error('Error hace falta valor de propiedad client_id', exit=False)
        if not self.client_secret:
            self.log.error('Error hace falta valor de propiedad client_secret', exit=False)
        if not self.file_url:
            self.log.error('Error hace falta valor de propiedad file_url', exit=False)
        if not self.dl_connection:
            self.log.error('Error hace falta valor de propiedad dl_connection', exit=False)
        if not self.container:
            self.log.error('Error hace falta valor de propiedad container', exit=False)
        return True
    
    def connectSharepoint(self):
        try:
            self.log.info('Credenciales de sharepoint')
            auth = AuthenticationContext(self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            self.log.error(f'Error credenciales de sharepoint', optExcInfo = sys.exc_info())

    def getFile(self, auth):
        try:
            self.log.info(f'Obtener documento {self.file_name}')
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)
            if data.status_code != 200:
                self.log.error(f'Error no se encontró documento {self.file_name}', exit=False)
                return
            
            return data
        except Exception as e:
            self.log.error(f'Error obtener documento de sharepoint', optExcInfo = sys.exc_info())

    def connectDataLake(self):
        try:
            self.log.info('Credenciales de Data Lake Azure')
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)
            return blob_client
        except Exception as e:
            self.log.error(f'Error credenciales de data lake azure', optExcInfo = sys.exc_info())

    def putFile(self, data, blob_client):
        try:
            self.log.info(f'Cargar documento {self.file_name}')
            blob_client.upload_blob(data.content, overwrite=True)
            self.log.info('Carga finalizada de forma exitosa')
        except Exception as e:
            self.log.error(f'Error cargar documento a data lake azure', optExcInfo = sys.exc_info())

    def copyFile(self):
        validation = self.valuesValidation()
        if not validation:
            return
        auth = self.connectSharepoint()
        if not auth:
            return
        data = self.getFile(auth)
        if not data:
            return
        blob_client = self.connectDataLake()
        if not blob_client:
            return
        self.putFile(data, blob_client)

def main(mytimer: func.TimerRequest) -> None:
    blob_base = os.environ.get('BLOB_BASE_INVENTORY_SUPPLY_DICTIONARY')
    url_sharepoint = os.environ.get('INVENTORY_DICTIONARY_URL_SHAREPOINT_SUPPLY')
    runSharepoint = SharepointToDataLake('Diccionario.xlsx',blob_base,url_sharepoint)
    runSharepoint.log.info(f'Inicio de Función Sharepoint Dictionary_Supply.xlsx', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info(f'Fin de Función Sharepoint Dictionary_Supply.xlsx', ignore=False)

    blob_base = os.environ.get('BLOB_BASE_INVENTORY_SUPPLY_DATA')
    url_sharepoint = os.environ.get('INVENTORY_DATA_URL_SHAREPOINT_SUPPLY')
    runSharepoint = SharepointToDataLake('FormatoFinalInventariosExternos.xlsx',blob_base,url_sharepoint)
    runSharepoint.log.info(f'Inicio de Función Sharepoint FormatoFinalInventariosExternos.xlsx', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info(f'Fin de Función Sharepoint FormatoFinalInventariosExternos.xlsx', ignore=False)