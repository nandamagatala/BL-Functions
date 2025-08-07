import requests

# ------------------------- CONFIG -------------------------
LOGIC_APP_URL = "https://prod-50.eastus2.logic.azure.com:443/workflows/aaae2130ab6c427a8f5522e05fc38c21/triggers/When_a_HTTP_request_is_received/paths/invoke?api-version=2016-10-01&sp=%2Ftriggers%2FWhen_a_HTTP_request_is_received%2Frun&sv=1.0&sig=FRqtJOy7CAjisAntaJr8K3tySFun9Kd7BmYOcondN-k"


# ------------------------- Main Function -------------------------
def main(mytimer: func.TimerRequest) -> None:

    logging.info(f"Azure Function triggered at: {utc_now.isoformat()} (UTC)")

    try:
        # Optional payload to Logic App
        payload = {}

        logging.info("Sending POST request to Logic App...")
        response = requests.post(LOGIC_APP_URL, json=payload)

        if response.status_code == 200:
            logging.info(" Logic App triggered successfully.")
        else:
            logging.error(f" Logic App trigger failed. Status: {response.status_code}, Response: {response.text}")

    except requests.exceptions.RequestException as req_err:
        logging.error(f" Network error while triggering Logic App: {req_err}")
    except Exception as ex:
        logging.error(f" Unexpected error: {ex}")
