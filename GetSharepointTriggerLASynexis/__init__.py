import requests
import logging
import json
import azure.functions as func
import datetime

import azure.functions as func
import os
import logging
import json
import requests
from datetime import datetime, timezone

# --------------------------------------------------------------------
# ENVIRONMENT VARIABLES
# --------------------------------------------------------------------
LOGIC_APP_URL = os.environ.get("LOGIC_APP_URL")
LOGIC_APP_SIG = os.environ.get("LOGIC_APP_SIG")

# --------------------------------------------------------------------
# AZURE FUNCTION ENTRY POINT (HTTP TRIGGER)
# --------------------------------------------------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    HTTP-triggered Azure Function
    Purpose: Trigger Daily File Ingestion Logic App
    No validation, no audit, no logging tables
    """

    logging.info("🚀 Daily File Ingestion HTTP trigger invoked")

    try:
        trigger_daily_file_ingestion()

        return func.HttpResponse(
            body=json.dumps({
                "status": "success",
                "message": "Daily file ingestion workflow triggered successfully",
                "timestamp": datetime.now(timezone.utc).isoformat()
            }),
            status_code=202,
            mimetype="application/json"
        )

    except Exception as e:
        logging.error(f"❌ Failed to trigger daily file ingestion: {str(e)}")

        return func.HttpResponse(
            body=json.dumps({
                "status": "failure",
                "error": str(e),
                "timestamp": datetime.now(timezone.utc).isoformat()
            }),
            status_code=500,
            mimetype="application/json"
        )


# --------------------------------------------------------------------
# LOGIC APP TRIGGER
# --------------------------------------------------------------------
def trigger_daily_file_ingestion() -> None:
    """
    Triggers Logic App which orchestrates Databricks daily ingestion workflow
    """

    payload = {
        "workflow_name": "daily_file_ingestion",
        "trigger_type": "http",
        "execution_date": datetime.now(timezone.utc).isoformat(),
        "source": "azure_function_http"
    }

    logic_app_trigger_url1 = (
        f"{LOGIC_APP_URL}"
        f"?api-version=2016-10-01"
        f"&sp=%2Ftriggers%2Fmanual%2Frun"
        f"&sv=1.0"
        f"&sig={LOGIC_APP_SIG}"
    )
    

    # ------------------------- CONFIG -------------------------
    logic_app_trigger_url = "https://prod-24.eastus2.logic.azure.com:443/workflows/1089af524fdf43cf9d5651ad04b3aa3d/triggers/When_an_HTTP_request_is_received/paths/invoke?api-version=2016-10-01&sp=%2Ftriggers%2FWhen_an_HTTP_request_is_received%2Frun&sv=1.0&sig=RvBQZd428NDWKLdNuACwvwzCNDlbYdBE35sHyyrOZZw"



    headers = {
        "Content-Type": "application/json"
    }

    response = requests.post(
        logic_app_trigger_url,
        headers=headers,
        json=payload,
        timeout=30
    )

    if response.status_code not in (200, 202):
        raise Exception(
            f"Logic App trigger failed. "
            f"Status: {response.status_code}, "
            f"Response: {response.text}"
        )
