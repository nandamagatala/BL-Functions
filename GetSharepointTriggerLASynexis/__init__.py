import requests

logic_app_url = "https://prod-32.eastus2.logic.azure.com:443/workflows/3148a5c4773247f3b5edeac3aa34f350/triggers/When_a_HTTP_request_is_received/paths/invoke?api-version=2016-10-01&sp=%2Ftriggers%2FWhen_a_HTTP_request_is_received%2Frun&sv=1.0&sig=BZk5kBF0dWoFlcPtJvc1oe7tc11CdU2cujtypcPD1ls"

payload = {}

response = requests.post(logic_app_url, json=payload)

if response.status_code == 200:
    print("Logic App triggered successfully.")
else:
    print(f"Failed to trigger Logic App: {response.text}")
