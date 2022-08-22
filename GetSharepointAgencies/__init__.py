import logging
import os
from datetime import date
import time

import azure.functions as func
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File

def get_logger_debug():
    logger = logging.getLogger('Extracción Sharepoint')
    #logger.addHandler(AzureEventHandler(connection_string=''))
    logger.setLevel(logging.INFO)
    #logger.warning('este es un warning')
    #logger.debug('este es un debug')
    #logger.error('este es un error')
    #logger.info('este es un info')
    return logger

GLOBALLOG = get_logger_debug()

class Settings():
    ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/" + str(int(time.time()))
    FILE_NAME = 'AGENCIES.xlsx'
    PATH = os.environ.get('BLOB_BASE_AGENCIES_BELIV') + ACTUAL_DATE + "/" + FILE_NAME
    URL = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    CLIENT_ID = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    CLIENT_SECRET = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    FILE_URL = os.environ.get('AGENCIES_URL_SHAREPOINT_BELIV_DATA')
    DL_CONNECTION = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    CONTAINER = os.environ.get('CONTAINER')


class SharepointToDataLake():
    def __init__(self):
        ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day) + "/" + str(int(time.time()))
        FILE_NAME = 'AGENCIES.xlsx'
        PATH = os.environ.get('BLOB_BASE_AGENCIES_BELIV') + ACTUAL_DATE + "/" + FILE_NAME
        self.file_name = Settings.FILE_NAME
        self.path = PATH
        self.url = Settings.URL
        self.client_id = Settings.CLIENT_ID
        self.client_secret = Settings.CLIENT_SECRET
        self.file_url = Settings.FILE_URL
        self.dl_connection = Settings.DL_CONNECTION
        self.container = Settings.CONTAINER

    def valuesValidation(self):
        if not self.file_name:
            GLOBALLOG.error('Error hace falta valor de propiedad file_name')
            return False
        if not self.path:
            GLOBALLOG.error('Error hace falta valor de propiedad path')
            return False
        if not self.url:
            GLOBALLOG.error('Error hace falta valor de propiedad url')
            return False
        if not self.client_id:
            GLOBALLOG.error('Error hace falta valor de propiedad client_id')
            return False
        if not self.client_secret:
            GLOBALLOG.error('Error hace falta valor de propiedad client_secret')
            return False
        if not self.file_url:
            GLOBALLOG.error('Error hace falta valor de propiedad file_url')
            return False
        if not self.dl_connection:
            GLOBALLOG.error('Error hace falta valor de propiedad dl_connection')
            return False
        if not self.container:
            GLOBALLOG.error('Error hace falta valor de propiedad container')
            return False
        return True

    def connectSharepoint(self):
        try:
            GLOBALLOG.info('Credenciales de sharepoint')
            auth = AuthenticationContext(authority_url=self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            GLOBALLOG.error(f'Error credenciales de sharepoint - {str(e)}')

    def getFile(self, auth):
        try:
            GLOBALLOG.info(f'Obtener documento {self.file_name}')
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)
            if data.status_code != 200:
                GLOBALLOG.error(f'Error no se encontró documento {Settings.FILE_NAME}')
                return
            return data
        except Exception as e:
            GLOBALLOG.error(f'Error obtener documento de sharepoint - {str(e)}')

    def connectDataLake(self):
        try:
            GLOBALLOG.info('Credenciales de Data Lake Azure')
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)
            return blob_client
        except Exception as e:
            GLOBALLOG.error(f'Error credenciales de data lake azure - {str(e)}')

    def putFile(self, data, blob_client):
        try:
            GLOBALLOG.info(f'Cargar documento {self.file_name}')
            blob_client.upload_blob(data.content, overwrite=True)
            GLOBALLOG.info('Carga finalizada de forma exitosa')
        except Exception as e:
            GLOBALLOG.error(f'Error cargar documento a data lake azure - {str(e)}')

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
    GLOBALLOG.info(f'Inicio de Función Sharepoint {Settings.FILE_NAME}')
    runSharepoint = SharepointToDataLake()
    runSharepoint.copyFile()
    GLOBALLOG.info(f'Fin de Función Sharepoint {Settings.FILE_NAME}')
    
