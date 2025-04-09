from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from GetSharepointNielsenDictionary.GlobalLog import GlobalLog
from azure.storage.blob import BlobServiceClient
from office365.sharepoint.files.file import File
from datetime import datetime
import sys
import os
import azure.functions as func

class SharepointToDataLake():
    def __init__(self):
        CURRENT_DATE = datetime.today().strftime('%Y/%m/%d')

        self.file_name = 'DiccionarioConjuntoNielsen.xlsx'
        self.path = os.environ.get('BLOB_BASE_NIELSEN_DICTIONARY_BELIV') + CURRENT_DATE + "/" + self.file_name
        self.file_url = os.environ.get('NIELSEN_DICTIONARY_URL_SHAREPOINT_BELIV_DATA')
        self.sharepoint_site_url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
        self.client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
        self.client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
        self.data_lake_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
        self.container = os.environ.get('CONTAINER')
        self.log = GlobalLog(self.file_name, CURRENT_DATE, 'NielsenDictionarySet')

    def validateValues(self):
        if not self.file_name:
            self.log.error('Error: Missing value for file_name', exit=False)
        if not self.path:
            self.log.error('Error: Missing value for path', exit=False)
        if not self.sharepoint_site_url:
            self.log.error('Error: Missing value for sharepoint_site_url', exit=False)
        if not self.client_id:
            self.log.error('Error: Missing value for client_id', exit=False)
        if not self.client_secret:
            self.log.error('Error: Missing value for client_secret', exit=False)
        if not self.file_url:
            self.log.error('Error: Missing value for file_url', exit=False)
        if not self.data_lake_connection:
            self.log.error('Error: Missing value for data_lake_connection', exit=False)
        if not self.container:
            self.log.error('Error: Missing value for container', exit=False)

    def connectToSharePoint(self):
        try:
            self.log.info('Authenticating to SharePoint...')
            auth_context = AuthenticationContext(self.sharepoint_site_url)
            auth_context.acquire_token_for_app(client_id=self.client_id, client_secret=self.client_secret)
            return auth_context
        except Exception as e:
            self.log.error('Error during SharePoint authentication', optExcInfo=sys.exc_info())

    def downloadFileFromSharePoint(self, auth_context):
        try:
            self.log.info(f'Downloading document {self.file_name}')
            client = ClientContext(self.sharepoint_site_url, auth_context)
            response = File.open_binary(client, self.file_url)
            if response.status_code != 200:
                self.log.error(f'Error: Document {self.file_name} not found')
                return
            return response
        except Exception as e:
            self.log.error('Error downloading document from SharePoint', optExcInfo=sys.exc_info())

    def connectToDataLake(self):
        try:
            self.log.info('Connecting to Azure Data Lake...')
            blob_service_client = BlobServiceClient.from_connection_string(self.data_lake_connection)
            blob_client = blob_service_client.get_blob_client(container=self.container, blob=self.path)
            return blob_client
        except Exception as e:
            self.log.error('Error connecting to Azure Data Lake', optExcInfo=sys.exc_info())

    def uploadFileToDataLake(self, file_data, blob_client):
        try:
            self.log.info(f'Uploading document {self.file_name}...')
            blob_client.upload_blob(file_data.content, overwrite=True)
            self.log.info('Upload completed successfully')
        except Exception as e:
            self.log.error('Error uploading document to Azure Data Lake', optExcInfo=sys.exc_info())

    def executeFileTransfer(self):
        self.validateValues()
        auth_context = self.connectToSharePoint()
        if not auth_context:
            return
        file_data = self.downloadFileFromSharePoint(auth_context)
        if not file_data:
            return
        blob_client = self.connectToDataLake()
        if not blob_client:
            return
        self.uploadFileToDataLake(file_data, blob_client)

def main(mytimer: func.TimerRequest) -> None:
    sharepoint_transfer = SharepointToDataLake()
    sharepoint_transfer.log.info(f'Starting SharePoint Function: {sharepoint_transfer.file_name}', ignore=False)
    sharepoint_transfer.executeFileTransfer()
    sharepoint_transfer.log.info(f'Finished SharePoint Function: {sharepoint_transfer.file_name}', ignore=False)
