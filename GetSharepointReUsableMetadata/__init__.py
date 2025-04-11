import os
import logging
from datetime import datetime, date
import azure.functions as func
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.authentication_context import AuthenticationContext
from databricks import sql

def check_sharepoint_file_exists(sharepoint_url, file_url):
    client_id = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_ID')
    logging.info(client_id)
    client_secret = os.environ.get('SHAREPOINT_BELIV_DATA_CLIENT_SECRET')
    ctx_auth = AuthenticationContext(sharepoint_url)
    if not ctx_auth.acquire_token_for_app(client_id=client_id, client_secret=client_secret):
            logging.info(sharepoint_url)
            logging.info(client_id)
            logging.info(client_secret)

            logging.info("Failed to authenticate with SharePoint ")
            return True
    ctx = ClientContext(sharepoint_url, ctx_auth)
    web = ctx.web
    ctx.load(web)
    ctx.execute_query()

    try:
        file = ctx.web.get_file_by_server_relative_url(file_url)
        ctx.load(file)
        ctx.execute_query()
        logging.info("File exists in SharePoint.")
        return True
    except Exception as e:
        logging.warning(f"File does not exist: {e}")
        return False


def insert_execution_record(config_id, file_name, file_path):
    try:
        server_hostname = 'adb-2702793180102599.19.azuredatabricks.net'
        http_path = '/sql/1.0/warehouses/87c4789c76dbf319'
        token = os.environ.get("DATABRICK_SQL_WAREHOUSE_ACCESS_TOKEN")

        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=token
        )

        now = datetime.utcnow()
        query = f"""
            INSERT INTO beliv_prd.synexis.File_Ingestion_Execution 
            (config_id, file_name, file_path, source, ingestion_date, status, start_time, end_time, error_message, last_updated)
            VALUES 
            ({config_id}, '{file_name}', '{file_path}', 'SharePoint', DATE('{now.date()}'), 'Pending', TIMESTAMP('{now}'), NULL, NULL, TIMESTAMP('{now}'))
        """
        cursor = connection.cursor()
        cursor.execute(query)
        connection.commit()
        cursor.close()
        connection.close()
        logging.info("Record inserted successfully.")

    except Exception as e:
        logging.error(f"Failed to insert record: {e}")


def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Triggered SharePoint ingestion check function.")

    sharepoint_url = os.environ.get('URL_SHAREPOINT_BELIV_DATA')
    file_path = os.environ.get('NIELSEN_DICTIONARY_URL_SHAREPOINT_BELIV_DATA')
    file_name = 'DiccionarioConjuntoNielsen.xlsx'

    if not check_sharepoint_file_exists(sharepoint_url, file_path):
        return func.HttpResponse("File not found in SharePoint.", status_code=404)

    try:
        server_hostname = 'adb-2702793180102599.19.azuredatabricks.net'
        http_path = '/sql/1.0/warehouses/87c4789c76dbf319'
        token = os.environ.get("DATABRICK_SQL_WAREHOUSE_ACCESS_TOKEN")

        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=token
        )

        cursor = connection.cursor()
        cursor.execute(f"SELECT config_id FROM beliv_prd.synexis.file_ingestion_config WHERE file_name = '{file_name}' AND active_flag = true")
        result = cursor.fetchone()

        if result:
            config_id = result[0]
            insert_execution_record(config_id, file_name, file_path)
            return func.HttpResponse("Ingestion execution record inserted.", status_code=200)
        else:
            return func.HttpResponse("No matching active config_id found.", status_code=404)

    except Exception as e:
        logging.error(f"Error during database operations: {e}")
        return func.HttpResponse(f"Error: {e}", status_code=500)
