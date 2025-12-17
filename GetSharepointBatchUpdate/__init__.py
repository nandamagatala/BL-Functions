import requests
import logging
import json
import azure.functions as func
import datetime


# ------------------------- CONFIG -------------------------
LOGIC_APP_URL = "https://prod-50.eastus2.logic.azure.com:443/workflows/aaae2130ab6c427a8f5522e05fc38c21/triggers/When_a_HTTP_request_is_received/paths/invoke?api-version=2016-10-01&sp=%2Ftriggers%2FWhen_a_HTTP_request_is_received%2Frun&sv=1.0&sig=FRqtJOy7CAjisAntaJr8K3tySFun9Kd7BmYOcondN-k"

# ------------------------- Main Function -------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info(f"{datetime.datetime.now().isoformat()} - Azure Function triggered")

    try:
        # Optional payload to Logic App
        payload = {}

        logging.info("Sending POST request to Logic App...")
        response = requests.post(LOGIC_APP_URL, json=payload)

        if response.status_code == 200:
            logging.info("Logic App triggered successfully.")
            return func.HttpResponse(
                json.dumps({"status": "success"}, default=str),
                status_code=200,
                mimetype="application/json"
            )
        else:
            logging.error(f"Logic App trigger failed. Status: {response.status_code}, Response: {response.text}")
            return func.HttpResponse(
                json.dumps({"status": "failure", "error": response.text}, default=str),
                status_code=response.status_code,
                mimetype="application/json"
            )

    except requests.exceptions.RequestException as req_err:
        logging.error(f"Network error while triggering Logic App: {req_err}")
        return func.HttpResponse(
            json.dumps({"status": "error", "message": str(req_err)}, default=str),
            status_code=500,
            mimetype="application/json"
        )
    except Exception as ex:
        logging.error(f"Unexpected error: {ex}")
        return func.HttpResponse(
            json.dumps({"status": "error", "message": str(ex)}, default=str),
            status_code=500,
            mimetype="application/json"
        )
