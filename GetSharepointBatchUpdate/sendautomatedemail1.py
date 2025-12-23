import os
import json
import msal
import base64
import requests
from enum import Enum
from azure.keyvault.secrets import SecretClient
from azure.identity import ClientSecretCredential
from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType

# Clase para mandar correos electrónicos
class SendAutomatedEmail():

    # Enum que detalla valores asociados al correo, ya sea si es de success, failure, etc
    class Event(Enum):
        SUCCESS = "success"
        FAILURE = "failure"
        WARNING = "warning"
        SUGGESTION = "suggestion"

    # Enum que detalla secciones del correo
    class Section(Enum):
        BODY = "body"
        ERRORS = "errors"
        WARNINGS = "warnings"
        SUGGESTIONS = "suggestions"
        SUCCESS = "success"

    # Método constructor de la clase para enviar correos
    def __init__(self, tenant_id, client_id, client_secret, pipeline_name, event):

        # Obtención de los secrets de Azure para obtener en el código
        key_vault_url = "https://kvbelivdataprod.vault.azure.net"
        credential = ClientSecretCredential(tenant_id, client_id, client_secret, additionally_allowed_tenants=["*"])
        secret_client = SecretClient(vault_url=key_vault_url, credential=credential)

        self.pipeline_name = pipeline_name
        self.event = event

        

        # Secrets de Azure necesarios para el envío de correos
        self.tenant_email = secret_client.get_secret("TENANT-ID-APPLICATION-EMAIL").value
        self.email_client_id = secret_client.get_secret("CLIENT-ID-APPLICATION-EMAIL").value
        self.email_client_secret = secret_client.get_secret("CLIENT-SECRET-APPLICATION-EMAIL").value
        self.email_account = secret_client.get_secret("ANALYTICS-EMAIL-EMAIL").value
        self.sharepoint_client_id = secret_client.get_secret("SHAREPOINT-BELIV-DATA-CLIENT-ID").value
        self.sharepoint_client_secret = secret_client.get_secret("SHAREPOINT-BELIV-DATA-CLIENT-SECRET").value

        # Instancias de header y endpoint a enviar los correos
        self.header_token = None
        self.endpoint = None

        # Autenticación para el correo
        self.auth()

        # SparkSession activa
        self.spark = SparkSession.builder.getOrCreate()

        # Leer directamente la tabla
        df = self.spark.table("beliv_prd.synexis.destinatarios_email")

        # Filtrar por pipeline y evento
        df_pipeline = df.filter(
            (df.pipeline_name == self.pipeline_name) &
            (df.event == self.event)
        )

        # Traer la primera coincidencia (o None si no hay)
        row = df_pipeline.limit(1).collect()
        if not row:
            self.recipients = None
            self.cc_recipients = None
            self.bcc_recipients = None
            self.subject = None
            self.preview_message = None
            self.salute = None
            self.table_name = None
            self.flow = None
            self.origin = None
            self.origin_type = None
            self.salute = None
        else:
            r = row[0]
            self.recipients = r["recipients"]
            self.cc_recipients = r["cc_recipients"]
            self.bcc_recipients = r["bcc_recipients"]
            self.subject = r["subject"]
            self.preview_message = r["preview_message"]
            self.salute = r["salute"]
            self.table_name = r["table_name"]
            self.flow = r["flow"]
            self.origin = r["origin"]
            self.origin_type = r["origin_type"]
            self.salute = r["salute"]

        # Instancia de más información para el correo
        self.body = None
        self.errors = None
        self.warnings = None
        self.suggestions = None
        self.success = None


    # Función para realizar la autenticación necesaria para usar el correo
    def auth(self):

        # URL del login de Microsoft para el correo
        authority = f"https://login.microsoftonline.com/{self.tenant_email}"

        # Instancia del correo a utilizar para enviar los mails
        app = msal.ConfidentialClientApplication(
            client_id=self.email_client_id,
            client_credential=self.email_client_secret,
            authority=authority,
        )

        # URL de la API de Microsoft para envío de correos
        scopes = ["https://graph.microsoft.com/.default"]

        # Resultado del token para la autenticación
        result = None
        result = app.acquire_token_silent(scopes, account=None)

        # Si el resultado es None, se intenta otra vez
        if (not result):
            print("No suitable token exists in cache. Let's get a new one from Azure Active Directory.")
            result = app.acquire_token_for_client(scopes=scopes)

        # Si hay token de autorización, se obtiene del resultado
        if ("access_token" in result):
            self.header_token = {"Authorization": "Bearer " + result["access_token"]}
            self.endpoint = f"https://graph.microsoft.com/v1.0/users/{self.email_account}/sendMail"

        # Si no hay token, se imprime el error
        else:
            print(result.get("error"))
            print(result.get("error_description"))
            print(result.get("correlation_id"))

    def saveLogs(self):
        try:
            ingest_date = datetime.now()
            recipients = self.recipients
            cc_recipients = self.cc_recipients
            bcc_recipients = self.bcc_recipients
            flow = self.flow
            origin = self.origin
            origin_type = self.origin_type
            salute = self.salute
            if self.errors is None:
                error = self.warnings
            else:
                error = self.errors
            notification_date = datetime.now().date()
            datos = [(ingest_date, flow, origin, origin_type, salute, error, recipients, cc_recipients, bcc_recipients, notification_date)]

            schema = StructType([
                StructField("ingest_date", TimestampType(), True),
                StructField("flow", StringType(), True),
                StructField("origin", StringType(), True),
                StructField("origin_type", StringType(), True),
                StructField("salute", StringType(), True),
                StructField("error", StringType(), True),
                StructField("recipients", StringType(), True),
                StructField("cc_recipients", StringType(), True),
                StructField("bcc_recipients", StringType(), True),
                StructField("notification_date", DateType(), True)
            ])

            df = self.spark.createDataFrame(datos, schema)
            
            if salute == "Equipo Beliv":
                df.write.mode("append").saveAsTable("beliv_prd.synexis.logs_notification")
            else:
                print("Nada que guardar aqui")
                
        except Exception as e:
            print(f"Error al guardar logs: {e}")


    # Función para agregar el código HTML al mail
    def addHTML(self, section, html):
        if (section == SendAutomatedEmail.Section.BODY.value):
            self.body = html
        elif (section == SendAutomatedEmail.Section.ERRORS.value):
            self.errors = html
        elif (section == SendAutomatedEmail.Section.WARNINGS.value):
            self.warnings = html
        elif (section == SendAutomatedEmail.Section.SUGGESTIONS.value):
            self.suggestions = html
        elif (section == SendAutomatedEmail.Section.SUCCESS.value):
            self.success = html
        else:
            raise Exception(f"No se tiene sección {section}.")


    # Función para enviar un attachment en el mail
    def addAttachment(self, file_path):

        # Manejo de errores si el archivo no existe
        if (not os.path.exists(file_path)):
            raise FileNotFoundError(f"El archivo {file_path} no existe.")

        # Apertura del archivo y lectura como bytes
        with open(file_path, "rb") as file:
            encoded_content = base64.b64encode(file.read()).decode("utf-8")

        # Instancia del attachment adjunto
        attachment = {
            "@odata.type": "#microsoft.graph.fileAttachment",
            "name": os.path.basename(file_path),
            "contentType": "application/octet-stream",
            "contentBytes": encoded_content,
        }

        # Attachment como propiedad de la clase
        self.attachment = attachment


    # Función que envía el email
    def sendEmail(self):
        
        # Construcción de ToRecipients a partir de self.recipients (separados por ;)
        to_recipients = []
        for recipient in str(self.recipients).split(";"):
            email = recipient.strip()
            if email:
                to_recipients.append({ "EmailAddress": { "Address": email } })

        # Construcción de CcRecipients a partir de self.cc_recipients (opcional)
        cc_recipients = []
        if self.cc_recipients and str(self.cc_recipients).strip():
            for cc in str(self.cc_recipients).split(";"):
                email = cc.strip()
                if email:
                    cc_recipients.append({ "EmailAddress": { "Address": email } })

        # Construcción de BccRecipients a partir de self.bcc_recipients (opcional)
        bcc_recipients = []
        if self.bcc_recipients and str(self.bcc_recipients).strip():
            for bcc in str(self.bcc_recipients).split(";"):
                email = bcc.strip()
                if email:
                    bcc_recipients.append({ "EmailAddress": { "Address": email } })

        # Payload del correo a enviar
        payload = {
            "Message": {
                "Subject": self.subject,
                "Body": {
                    "ContentType": "HTML",
                    "Content": self.body if (self.body) else self.generateHTML()
                },
                "ToRecipients": to_recipients
            },
            "SaveToSentItems": "false"
        }

        # Agregar CC solo si hay elementos
        if cc_recipients:
            payload["Message"]["CcRecipients"] = cc_recipients

        # Agregar BCC solo si hay elementos
        if bcc_recipients:
            payload["Message"]["BccRecipients"] = bcc_recipients

        # Agregación del attachment si existe
        if hasattr(self, "attachment"):
            payload["Message"]["Attachments"] = [self.attachment]

        # Método POST de HTTP para el envío del correo
        response = requests.post(self.endpoint, headers=self.header_token, json=payload)

        
        # Manejo de la respuesta al POST
        if response.ok:
            print("Sent email successfully")
        else:
            print(response.json())


    # Función para generar el mensaje inicial del correo
    def generateFirstMessage(self):
        if (self.success):
            return ""
        else:
            return f"""
                <p
                    class="sm-leading-32"
                    style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; margin: 0; margin-bottom: 16px; font-size: 22px; font-weight: 600; color: #263238;"
                >
                    Hemos detectado ciertas inconsistencias para la tabla {self.table_name} y esperamos puedas resolverlos! 🦾🚀⚙️
                </p>
            """


    # Función para generar un listado de errores
    def generateErrors(self):
        if (not self.errors):
            return ""
        else:
            self.saveLogs()
            return f"""
                <hr style="width: 50%; text-align: left; margin-left:0;">
                <ul style="margin-bottom: 24px;">
                    {self.errors}
                </ul>
            """


    # Función para generar un listado de advertencias
    def generateWarnings(self):
        if (not self.warnings):
            return ""
        else:
            self.saveLogs()
            return f"""
                <hr style="width: 50%; text-align: left; margin-left:0;">
                <ul style="margin-bottom: 24px;">
                    {self.warnings}
                </ul>
            """


    # Función para generar un listado de sugerencias
    def generateSuggestions(self):
        if (not self.suggestions):
            return ""
        else:
            return f"""
                <hr style="width: 50%; text-align: left; margin-left:0;">
                <ul style="margin-bottom: 24px;">
                    {self.suggestions}
                </ul>
            """


    # Función para generar código de HTML para el success
    def generateSuccess(self):
        if (not self.success):
            return ""
        else:
            if (self.table_name == '' or self.table_name is None):
                return f"""
                    <hr style="width: 50%; text-align: left; margin-left:0;">
                    <ul style="margin-bottom: 24px;">
                        {self.success}
                    </ul>
                """
            else:                
                return f"""
                    <hr style="width: 50%; text-align: left; margin-left:0;">
                    <p style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; margin-top: 0; font-size: 20px; font-weight: 700; color: #6918FFC4;">
                        Nueva carga de registros en {self.table_name}
                    </p>
                    <ul style="margin-bottom: 24px;">
                        {self.success}
                    </ul>
                """


    # Función para generar el HTML del correo
    def generateHTML(self):
        return """
            <!DOCTYPE html>
            <html
                lang="es"
                xmlns:v="urn:schemas-microsoft-com:vml"
                xmlns:o="urn:schemas-microsoft-com:office:office"
            >
                <head>
                    <meta charset="utf-8" />
                    <meta name="x-apple-disable-message-reformatting" />
                    <meta http-equiv="x-ua-compatible" content="ie=edge" />
                    <meta name="viewport" content="width=device-width, initial-scale=1" />
                    <meta
                        name="format-detection"
                        content="telephone=no, date=no, address=no, email=no"
                    />
                    <title>Warnings</title>
                    <link
                        href="https://fonts.googleapis.com/css?family=Montserrat:ital,wght@0,200;0,300;0,400;0,500;0,600;0,700;0,800;0,900;1,200;1,300;1,400;1,500;1,600;1,700"
                        rel="stylesheet"
                        media="screen"
                    />
                    <style>
                        .hover-underline:hover {
                            text-decoration: underline !important;
                        }
                        @media (max-width: 600px) {
                            .sm-w-full {
                                width: 100% !important;
                            }
                            .sm-px-24 {
                                padding-left: 24px !important;
                                padding-right: 24px !important;
                            }
                            .sm-py-32 {
                                padding-top: 32px !important;
                                padding-bottom: 32px !important;
                            }
                            .sm-leading-32 {
                                line-height: 32px !important;
                            }
                        }
                    </style>
                </head>
            """ + f"""
                <body style="margin: 0; width: 100%; padding: 0; word-break: break-word; -webkit-font-smoothing: antialiased; background-color: #eceff1;">
                    <div style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; display: none;">
                        {self.preview_message}
                    </div>
                    <div
                        role="article"
                        aria-roledescription="email"
                        aria-label="Account Deactivated 😔"
                        lang="es"
                        style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly;"
                    >
                        <table style="width: 100%; font-family: Montserrat, -apple-system, 'Segoe UI', sans-serif;" cellpadding="0" cellspacing="0" role="presentation">
                            <tr>
                                <td align="center" style="mso-line-height-rule: exactly; background-color: #eceff1; font-family: Montserrat, -apple-system, 'Segoe UI', sans-serif;">
                                    <table class="sm-w-full" style="width: 85%;" cellpadding="0" cellspacing="0" role="presentation">
                                        <tr>
                                            <td align="center" class="sm-px-24" style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly;">
                                                <table style="width: 100%;" cellpadding="0" cellspacing="0" role="presentation">
                                                    <tr>
                                                        <td class="sm-px-24" style="mso-line-height-rule: exactly; border-radius: 4px; background-color: #ffffff; padding: 48px; text-align: left; font-family: Montserrat, -apple-system, 'Segoe UI', sans-serif; font-size: 16px; line-height: 24px; color: #626262;">
                                                            <p style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; margin-top: 0; font-size: 24px; font-weight: 700; color: #50b0ff;">
                                                                {self.salute}
                                                            </p>
                                                                {self.generateErrors()}
                                                                {self.generateWarnings()}
                                                                {self.generateSuggestions()}
                                                                {self.generateSuccess()}
                                                            <table style="width: 100%;" cellpadding="0" cellspacing="0" role="presentation">
                                                                <tr>
                                                                    <td style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; padding-top: 32px; padding-bottom: 32px;">
                                                                        <div style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; height: 1px; background-color: #eceff1; line-height: 1px;">
                                                                            &zwnj;
                                                                        </div>
                                                                    </td>
                                                                </tr>
                                                            </table>
                                                            <p style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; margin: 0; margin-bottom: 16px;">
                                                                Gracias, <br />Data Engineering Team - Beliv
                                                            </p>
                                                        </td>
                                                    </tr>
                                                    <tr>
                                                        <td style="font-family: 'Montserrat', sans-serif; mso-line-height-rule: exactly; height: 20px;"></td>
                                                    </tr>
                                                </table>
                                            </td>
                                        </tr>
                                    </table>
                                </td>
                            </tr>
                        </table>
                    </div>
                </body>
            </html>
        """