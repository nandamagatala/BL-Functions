import requests

logic_app_url = "https://prod-50.eastus2.logic.azure.com:443/workflows/aaae2130ab6c427a8f5522e05fc38c21/triggers/When_a_HTTP_request_is_received/paths/invoke?api-version=2016-10-01&sp=%2Ftriggers%2FWhen_a_HTTP_request_is_received%2Frun&sv=1.0&sig=FRqtJOy7CAjisAntaJr8K3tySFun9Kd7BmYOcondN-k"

payload = {}

response = requests.post(logic_app_url, json=payload)

# check the status

if response.status_code == 200:
    print("Logic App triggered successfully.")
else:
    print(f"Failed to trigger Logic App: {response.text}")
