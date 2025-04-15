import os
import sys
from datetime import date
from azure.storage.blob import BlobServiceClient
from office365.runtime.auth.authentication_context import AuthenticationContext
from office365.sharepoint.client_context import ClientContext
from office365.sharepoint.files.file import File
import logging
import azure.functions as func  # Required for Azure Functions

def main(req: func.HttpRequest) -> func.HttpResponse:
    # Azure Blob Storage Configuration
    dl_connection = os.environ.get('STORAGE_DLBELIVDATA_CONNECTION')
    logging.info(dl_connection)
    container_name = os.environ.get('CONTAINER')
    logging.info(container_name)
    
    upload_path = 'nielsen/beliv_centro_america/jugos_nectares/dev/2025/03/17/DiccionarioConjuntoNielsen.xlsx'

    # SharePoint Configuration
    sharepoint_url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    logging.info(sharepoint_url)
    file_url =  os.environ.get('NIELSEN_DICTIONARY_URL_SHAREPOINT_BELIV_DATA')
    logging.info(file_url)
    file_name = 'DiccionarioConjuntoNielsen.xlsx'
    logging.info(file_name)

    # Client ID and Secret 
    client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    logging.info(client_id)
    client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    logging.info('client_secret')
    logging.info(client_secret)

    # ----------------------------- SharePoint Authentication -----------------------------
    try:
        auth = AuthenticationContext(sharepoint_url)
        if not auth.acquire_token_for_app(client_id=client_id, client_secret=client_secret):
            logging.error("Failed to authenticate with SharePoint ")
            return

        ctx = ClientContext(sharepoint_url, auth)
        web = ctx.web
        ctx.load(web)
        ctx.execute_query()
        logging.info("Connected to SharePoint Site ")
    except Exception as e:
        logging.error("Authentication or connection failed ")
        return

    # ----------------------------- Fetching File from SharePoint -----------------------------
    try:
        response = File.open_binary(ctx, file_url)
        file_content = response.content
        logging.info("File successfully fetched from SharePoint ")
    except Exception as e:
        logging.error("Error fetching file from SharePoint")
        return

    # ----------------------------- Azure Blob Storage Upload -----------------------------
    try:
        blob_service_client = BlobServiceClient.from_connection_string(dl_connection)
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=upload_path)

        # Upload file to Blob Storage
        blob_client.upload_blob(file_content, overwrite=True)
        logging.info("File  successfully uploaded to Azure Blob Storage at path")
    except Exception as e:
        logging.error("Error uploading file to Blob Storage ")
    return func.HttpResponse("Success: File fetched from SharePoint and uploaded to Blob Storage", status_code=200)
