from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from GetSharepointDiccionarioNoCBC.GlobalLog import GlobalLog
from azure.storage.blob import BlobServiceClient
from office365.sharepoint.files.file import File
from openpyxl import load_workbook, Workbook
from datetime import date
import base64
import sys
import io
import os
import azure.functions as func

class SharepointToDataLake():
    def __init__(self):
        ACTUAL_DATE = str(date.today().year) + "/" + str(date.today().month) + "/" + str(date.today().day)

        self.file_name_dict = 'diccionario_ventas.xlsx'
        self.file_name_client = 'diccionario_clientes.xlsx'
        self.file_name_channel = 'diccionario_canales.xlsx'
        self.file_name_regions = 'diccionario_regiones.xlsx'
        self.file_name_currency = 'diccionario_divisas.xlsx'
        self.file_name_china = 'diccionario_china.xlsx'
        self.path_first_sheet  = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_dict
        self.path_second_sheet = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_client
        self.path_third_sheet  = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_channel
        self.path_fourth_sheet = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_regions
        self.path_fifth_sheet  = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_currency
        self.path_china  = os.environ.get('BLOB_NO_CBC_DICCIONARIO_BELIV') + "/" + self.file_name_china
        self.url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.file_url = os.environ.get('NO_CBC_DICCIONARIO_URL_SHAREPOINT_BELIV_DATA')
        self.file_url_china = os.environ.get('CHINA_DICTIONARY_URL_SHAREPOINT')
        self.dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog(self.file_name_dict, ACTUAL_DATE, "Diccionario de SKU'S No CBC")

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

    def putFile(self, bytesWorksheet, blob_client,file):
        try:
            self.log.info(f'Cargar documento {file}')
            with io.BytesIO() as output:
                wb = Workbook()
                ws = wb.active
                for row in bytesWorksheet.rows:
                    ws.append([cell.value for cell in row])
                wb.save(output)
                output.seek(0)
                blob_client.upload_blob(output.read(), overwrite=True)
            self.log.info('Carga finalizada de forma exitosa')
        except Exception as e:
            self.log.error(e)
            self.log.error('Error cargar documento a data lake azure', optExcInfo=sys.exc_info())

    def workbookBytesSheet(self, bytesFile,sheetNumber):
        try:
            self.log.info('Obtener bytes de documento')
            workbook = load_workbook(filename=io.BytesIO(bytesFile))
            sheet = workbook.worksheets[sheetNumber]
            return sheet
        except Exception as e:
            self.log.error('Error obtener bytes de documento', optExcInfo=sys.exc_info())

    def download_upload(self,auth, path_sheet,sheet_number,text_sheet):
        if text_sheet == 'Diccionario China':
            data_sheet = self.getFile(auth, self.file_url_china)            
        else:
            data_sheet = self.getFile(auth, self.file_url)
        if not data_sheet:
            return
        blob_client = self.connectDataLake(path_sheet)
        if not blob_client:
            return
        data_sheet = self.workbookBytesSheet(data_sheet.content,sheet_number)
        if not data_sheet:
            return
        self.putFile(data_sheet,blob_client,text_sheet)

    def copyFile(self):
        self.valuesValidation()
        auth = self.connectSharepoint()
        if not auth:
            return
        self.download_upload(auth,self.path_first_sheet ,0,'Diccionario Ventas')
        self.download_upload(auth,self.path_second_sheet,1,'Diccionario Clientes')
        self.download_upload(auth,self.path_third_sheet ,2,'Diccionario Canales')
        self.download_upload(auth,self.path_fourth_sheet,3,'Diccionario Regiones')
        self.download_upload(auth,self.path_fifth_sheet ,4,'Diccionario Divisas')
        self.download_upload(auth,self.path_china ,0,'Diccionario China')

def main(mytimer: func.TimerRequest) -> None:
    runSharepoint = SharepointToDataLake()
    runSharepoint.log.info(f'Inicio de Función Sharepoint {runSharepoint.file_name_dict}', ignore=False)
    runSharepoint.copyFile()
    runSharepoint.log.info(f'Fin de Función Sharepoint {runSharepoint.file_name_dict}', ignore=False)