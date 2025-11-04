#%pip install msal

token = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-TOKEN')
repo = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-REPO')
branch = dbutils.secrets.get(scope='kvBelivDataProd', key='LIBRARY-TOOLS-BRANCH')

%pip install azure-storage-blob
%pip install pandas
%pip install fsspec
%pip install pyarrow
%pip install openpyxl
%pip install fastparquet
%pip install git+https://{token}@dev.azure.com/{repo}@{branch}

%pip install azure-identity azure-keyvault-secrets
%pip install openpyxl
%pip install Office365-REST-Python-Client


from sendemail import SendEmail

# dbutils.library.restartPython()

import yaml
import json
import msal
import requests
from pyspark.sql.functions import col
from datetime import datetime



# ------------------ Config Loader ------------------ #
class ConfigLoader:
    def __init__(self, rule_path, registry_path):
        self.rule_path = rule_path
        self.registry_path = registry_path
        self.rules = []
        self.recipients = {}
        self.on_call_rotation = []
        self.job_name = "generic_etl_job"
        self.email_config = {}

    def load_configs(self):
        with open(self.rule_path, "r") as f:
            self.rules = yaml.safe_load(f).get("rules", [])

        with open(self.registry_path, "r") as f:
            registry = json.load(f)
            self.recipients = registry.get("recipients", {})
            self.on_call_rotation = registry.get("on_call_rotation", [])
            self.job_name = registry.get("job", "generic_etl_job")
            self.email_config = registry.get("email_config", {})


# ------------------ Rule Object ------------------ #
class NotificationRule:
    def __init__(self, name, rule_type, condition_expr, notify_key):
        self.name = name
        self.rule_type = rule_type
        self.condition_expr = condition_expr
        self.notify_key = notify_key

    @classmethod
    def from_dict(cls, rule_dict):
        return cls(
            name=rule_dict.get("name"),
            rule_type=rule_dict.get("type"),
            condition_expr=rule_dict.get("condition"),
            notify_key=rule_dict.get("notify_key")
        )


# ------------------ Notification Engine ------------------ #
class Notifier:
    def __init__(self, recipients, on_call_rotation, email_config):
        self.recipients = recipients
        self.on_call_rotation = on_call_rotation
        self.email_config = email_config

    def notify(self, rule_type, notify_key, df, rule_name):
        notify_list = self.recipients.get(notify_key, [])
        if rule_type == "error":
            notify_list += self.on_call_rotation[:1]

        if not notify_list:
            print("⚠️ No recipients defined for notify_key:", notify_key)
            return

        # Email message preparation
        subject = f"[{rule_type.upper()} ALERT] - Rule: {rule_name}"
        # body = df.select("workflow_name", "notebook_name", "status", "error_message", "start_time", "end_time")._jdf.showString(1000, 20, False)
        body = df.select(
            "info_type", 
         "table_name", "error_message"
        ).toPandas().to_string(index=False)

        # Send email
        mailer = SendEmail(
            tenant_email=self.email_config.get("tenant_email"),
            client_id=self.email_config.get("client_id"),
            client_secret=self.email_config.get("client_secret"),
            email_account=self.email_config.get("email_account"),
            recipients=";".join(notify_list),
            subject=subject,
            body=body.replace('\n', '<br>')  # HTML formatting
        )
        mailer.auth()
        mailer.sendEmail()

# ------------------ Main Orchestrator ------------------ #
class LogProcessor:
    def __init__(self, config_loader, notifier):
        self.config_loader = config_loader
        self.notifier = notifier
        self.log_df = spark.read.format("delta").table("beliv_prd.synexis.data_event_log")

    def evaluate_and_notify(self):
        for rule_dict in self.config_loader.rules:
            rule = NotificationRule.from_dict(rule_dict)
            matched_df = self.log_df.filter(rule.condition_expr)
            if matched_df.count() > 0:
                self.notifier.notify(
                    rule.rule_type,
                    rule.notify_key,
                    matched_df,
                    rule.name
                )

sendemail = SendEmail(
    dbutils.secrets.get(scope='kvBelivDataProd', key='TENANT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-ID-APPLICATION-KV')
    ,dbutils.secrets.get(scope='kvBelivDataProd', key='CLIENT-SECRET-APPLICATION-KV')
    ,"kinaxis_consultor1@be-liv-externos.com" #only Recipients emails
    ,"Test from notebook"
    ,"<h1>Test2 </h1>")

sendemail.auth()


sendemail.sendEmail()


# {
#   "recipients": {
#     "data_team": ["team@example.com"]
#   },
#   "on_call_rotation": ["oncall@example.com"],
#   "job": "daily_data_pipeline",
#   "email_config": {
#     "tenant_email": "YOUR_TENANT_ID",
#     "client_id": "YOUR_CLIENT_ID",
#     "client_secret": "YOUR_SECRET",
#     "email_account": "sender@example.com"
#   }
# }


# print(sendemail.tenant_email)
# print(sendemail.secret_client.get_secret("LIBRARY-TOOLS-TOKEN").value)
#  = secret_client.get_secret("TENANT-ID-APPLICATION-EMAIL").value
# self.email_client_id = secret_client.get_secret("CLIENT-ID-APPLICATION-EMAIL").value
# self.email_client_secret = secret_client.get_secret("CLIENT-SECRET-APPLICATION-EMAIL").value
# self.email_account = secret_client.get_secret("ANALYTICS-EMAIL-EMAIL").value