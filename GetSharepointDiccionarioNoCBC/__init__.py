import io
import os
import sys
from datetime import date

import azure.functions as func
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
from GetSharepointDiccionarioNoCBC.GlobalLog import GlobalLog
import pandas as pd


class SharepointToDataLake():
    def __init__(self):
        ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

        self.file_name_dict = 'diccionario_ventas.xlsx'
        self.file_name_client = 'diccionario_clientes.xlsx'
        self.path_first_sheet = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_dict
        self.path_second_sheet = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_client
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_url = os.environ.get('NO_CBC_DICCIONARIO_URL_SHAREPOINT_BELIV_DATA')
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog(self.file_name_dict, ACTUAL_DATE, 'Diccionario Ventas')

    def valuesValidation(self):
        if not self.file_name_dict:
            self.log.error('Error hace falta valor de propiedad file_name', exit=False)
        if not self.path_first_sheet:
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

    def connectSharepoint(self):
        try:
            self.log.info('Credenciales de sharepoint')
            auth = AuthenticationContext(url=self.url)
            auth.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth
        except Exception as e:
            self.log.error('Error credenciales de sharepoint', optExcInfo=sys.exc_info())

    def getFile(self, auth,file_url):
        try:
            self.log.info(f'Obtener documento {self.file_name_dict}')
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, file_url)
            if data.status_code != 200:
                self.log.error(f'Error no se encontró documento {self.file_name_dict}')
                return
            return data
        except Exception as e:
            self.log.error('Error obtener documento de sharepoint', optExcInfo=sys.exc_info())

    def connectDataLake(self,path):
        try:
            self.log.info('Credenciales de Data Lake Azure')
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=path)
            return blob_client
        except Exception as e:
            self.log.error('Error credenciales de data lake azure', optExcInfo=sys.exc_info())

    def putFile(self, dataframe, blob_client):
        try:
            self.log.info(f'Cargar documento {self.file_name_dict}')
            with io.BytesIO() as output:
                writer = pd.ExcelWriter(output, engine='xlsxwriter')
                dataframe.to_excel(writer, sheet_name='Sheet1', index=False)
                writer.save()
                content = output.getvalue()
            blob_client.upload_blob(content, overwrite=True)
            self.log.info('Carga finalizada de forma exitosa')
        except Exception as e:
            self.log.error(e)
            self.log.error('Error cargar documento a data lake azure', optExcInfo=sys.exc_info())

    def copyFile(self):
        self.valuesValidation()
        auth = self.connectSharepoint()
        if not auth:
            return
        data_first_sheet = self.getFile(auth, self.file_url)
        if not data_first_sheet:
            return
        blob_client = self.connectDataLake(self.path_first_sheet)
        if not blob_client:
            return
        data = pd.read_excel(io.BytesIO(data_first_sheet.content), sheet_name=0)
        self.putFile(data, blob_client)
        # LOAD SECOND SHEET
        data_second_sheet = self.getFile(auth, self.file_url)
        if not data_second_sheet:
            return
        
        blob_client = self.connectDataLake(self.path_second_sheet)
        if not blob_client:
            return
        data = pd.read_excel(io.BytesIO(data_second_sheet.content), sheet_name=1)
        self.log.info('.'*75)
        self.log.info(data)
        self.putFile(data, blob_client)
        

def main(mytimer: func.TimerRequest) -> None:
    runSharepoint = SharepointToDataLake()
    print('iniciando proceso')
    runSharepoint.log.info(f'Inicio de Función Sharepoint {runSharepoint.file_name_dict}', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info(f'Fin de Función Sharepoint {runSharepoint.file_name_dict}', ignore=False)