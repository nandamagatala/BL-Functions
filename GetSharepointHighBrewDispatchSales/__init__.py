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
from GetSharepointHighBrewDispatchSales.GlobalLog import GlobalLog

class SharepointToDataLake():
    def __init__(self):
        ACTUAL_DATE = datetime.today().strftime('%Y/%m/%d')
        
        self.file_name = 'HB_Orders.csv'
        self.path = os.environ.get('BLOB_BASE_HB_DISPATCH_SALES') + ACTUAL_DATE + "/" + self.file_name
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_url = os.environ.get('HB_DISPATCH_SALES_URL_SHAREPOINT_BELIV_DATA')
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog(self.file_name, ACTUAL_DATE.replace('/0','/'), 'High Brew Dispatch Sales')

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

    def getFile(self, auth) -> Response:
        try:
            self.log.info(f'Obtener documento {self.file_name}')
            client = ClientContext(self.url, auth)
            data = File.open_binary(client, self.file_url)
            if data.status_code != 200:
                self.log.error(f'Error no se encontró documento {self.file_name}')
                return
            return data
        except Exception as e:
            self.log.error('Error obtener documento de sharepoint', optExcInfo=sys.exc_info())

    def connectDataLake(self) -> BlobClient:
        try:
            self.log.info('Credenciales de Data Lake Azure')
            blob_service_client = BlobServiceClient.from_connection_string(self.dl_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)
            return blob_client
        except Exception as e:
            self.log.error('Error credenciales de data lake azure', optExcInfo=sys.exc_info())

    def create_csv(self, data: Response, sheet_name: str):
        try:
            self.log.info(f'Convirtiendo el archivo a csv')
            
            bytes_file_obj = io.BytesIO()
            bytes_file_obj.write(data.content)
            bytes_file_obj.seek(0) #set file object to start

            #read excel file and each sheet into pandas dataframe 
            df = pd.read_excel(bytes_file_obj, engine='openpyxl', sheet_name=sheet_name)
            new_data = df.to_csv(index=None, header=True)

            self.log.info('Se convirtió el archivo de forma exitosa')

            return new_data
        except Exception as e:
            self.log.error('Error cargar documento a data lake azure', optExcInfo=sys.exc_info())
    
    def putFile(self, data, blob_client: BlobClient):
        try:
            self.log.info(f'Cargar documento {self.file_name}')
            blob_client.upload_blob(data, overwrite=True)
            self.log.info('Carga finalizada de forma exitosa')
        except Exception as e:
            self.log.error('Error cargar documento a data lake azure', optExcInfo=sys.exc_info())

    def copyFile(self):
        self.valuesValidation()
        auth = self.connectSharepoint()
        if not auth:
            return
        data = self.getFile(auth)
        if not data:
            return
        data = self.create_csv(data, 'Exported Data')
        blob_client = self.connectDataLake()
        if not blob_client:
            return
        self.putFile(data, blob_client)

def main(mytimer: func.TimerRequest) -> None:
    runSharepoint = SharepointToDataLake()
    runSharepoint.log.info('Inicio de Función Sharepoint', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info('Fin de Función Sharepoint', ignore=False)