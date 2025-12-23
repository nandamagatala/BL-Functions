import msal
import requests
import json
# from azure.keyvault.secrets import SecretClient
# from azure.identity import ClientSecretCredential


class SendEmail:

    def __init__(self, tenant_email, client_id, client_secret, recipients, subject, body):
        self.recipients = recipients
        self.subject = subject
        self.body = body
        self.header_token = None
        self.endpoint = None

        # key_vault_url = "https://kvbelivdataprod.vault.azure.net"
        # credential = ClientSecretCredential(tenant_email, client_id, client_secret, additionally_allowed_tenants=["*"])
        # secret_client = SecretClient(vault_url=key_vault_url, credential=credential)
        #
        # self.tenant_email = secret_client.get_secret("TENANT-ID-APPLICATION-EMAIL").value
        # self.email_client_id = secret_client.get_secret("CLIENT-ID-APPLICATION-EMAIL").value
        # self.email_client_secret = secret_client.get_secret("CLIENT-SECRET-APPLICATION-EMAIL").value
        # self.email_account = secret_client.get_secret("ANALYTICS-EMAIL-EMAIL").value

        # Secrets de Azure necesarios para el envío de correos
        self.tenant_email = "e9193073-ba8b-4e38-8647-ba6687270821"
        self.email_client_id = "d93ad5a8-1265-48e7-b876-2fde1daddb4b    "
        self.email_client_secret = "u2U8Q~U8eooqNi7hw8cPbEeiTvQZs9LPom_eDcm1"
        self.email_account = "analytics@be-liv.com"

        self.auth()

    def auth(self):
        authority = f"https://login.microsoftonline.com/{self.tenant_email}"

        app = msal.ConfidentialClientApplication(
            client_id=self.email_client_id,
            client_credential=self.email_client_secret,
            authority=authority)

        scopes = ["https://graph.microsoft.com/.default"]

        result = None
        result = app.acquire_token_silent(scopes, account=None)

        if not result:
            print("No suitable token exists in cache. Let's get a new one from Azure Active Directory.")
            result = app.acquire_token_for_client(scopes=scopes)

        if "access_token" in result:
            self.header_token = {'Authorization': 'Bearer ' + result['access_token']}
            self.endpoint = f"https://graph.microsoft.com/v1.0/users/{self.email_account}/sendMail"
        else:
            print(result.get("error"))
            print(result.get("error_description"))
            print(result.get("correlation_id"))

    def sendEmail(self):
        recipients = '['
        comma = ""
        for recipient in self.recipients.split(";"):
            recipients += comma + '{ "EmailAddress": { "Address": "' + recipient + '"} }'
            comma = ','
        recipients += ']'
        print(recipients)
        payload = {'Message': {'Subject': self.subject,
                               'Body': {'ContentType': 'HTML', 'Content': self.body},
                               'ToRecipients': json.loads(recipients)},
                   'SaveToSentItems': 'false'
                   }
        r = requests.post(self.endpoint, headers=self.header_token, json=payload)
        if r.ok:
            print('Sent email successfully')
        else:
            print(r.json())
