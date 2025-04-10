import logging
import azure.functions as func
import requests
import os


def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Triggered Azure Function to call another Azure Function.")

    try:
        url = "https://fnsharepointbelivdatadev.azurewebsites.net/api/GetSharepointNielsenReuseable"
        key = 'GP6DW_vJCiJoBI7WTq4GKGXPpky-gHkrnOvdfDznbUGhAzFuymFfJg=='  # Use env or Key Vault in real code

        full_url = f"{url}?code={key}"
        response = requests.post(full_url, verify=False)

        return func.HttpResponse(
            f"Status code: {response.status_code}\nResponse: {response.text}",
            status_code=200
        )
    
    except Exception as e:
        logging.error(f"Error occurred: {e}")
        return func.HttpResponse(f"Internal error: {str(e)}", status_code=500)
