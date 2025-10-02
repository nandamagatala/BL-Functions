import azure.functions as func
import logging
import json
from datetime import datetime
import databricks.sql as sql



ENVIRONMENT = 'dev'
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = 'adb-2702793180102599.19.azuredatabricks.net'
SYNEXYS_DATABRICKS_ACCESS_TOKEN = 'dapiaab2025d5b525ac13cbe25448bb2c03b-3'
SYNEXYS_DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/87c4789c76dbf319'



def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Function 3: Batch Status Updater
    Updates overall batch status and counts
    """
    try:
        req_body = req.get_json()
        
        batch_execution_id = req_body.get('batch_execution_id')
        action = req_body.get('action')  # 'update_layer' or 'finalize_batch'
        
        if not batch_execution_id or not action:
            return func.HttpResponse(
                json.dumps({"error": "batch_execution_id and action are required"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        if action == 'update_layer':
            return update_layer_results(req_body)
        elif action == 'finalize_batch':
            return finalize_batch(req_body)
        else:
            return func.HttpResponse(
                json.dumps({"error": "Invalid action"}),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except Exception as e:
        logging.error(f"Error in BatchStatusUpdater: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def update_layer_results(req_body: dict) -> func.HttpResponse:
    """Update batch with layer execution results"""
    try:
        batch_execution_id = req_body['batch_execution_id']
        layer = req_body.get('layer', 'Unknown')
        
        # Count results from layer
        completed_count = req_body.get('completed_count', 0)
        failed_count = req_body.get('failed_count', 0)
        skipped_count = req_body.get('skipped_count', 0)
        
        # Update batch execution log with layer results
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                successful_workflows = successful_workflows + %s,
                failed_workflows = failed_workflows + %s,
                skipped_workflows = skipped_workflows + %s,
                last_updated_at = %s
            WHERE batch_execution_id = %s
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    completed_count,
                    failed_count,
                    skipped_count,
                    datetime.now(),
                    batch_execution_id
                ))
            conn.commit()

        logging.info(f"Updated batch {batch_execution_id} with layer {layer} results: "
                    f"success={completed_count}, failed={failed_count}, skipped={skipped_count}")

        return func.HttpResponse(
            json.dumps({
                "status": "updated",
                "batch_execution_id": batch_execution_id,
                "layer": layer,
                "updates": {
                    "successful_workflows": completed_count,
                    "failed_workflows": failed_count,
                    "skipped_workflows": skipped_count
                }
            }),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error updating layer results: {str(e)}")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": f"Failed to update layer results: {str(e)}"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def finalize_batch(req_body: dict) -> func.HttpResponse:
    """Finalize batch execution with final status"""
    try:
        batch_execution_id = req_body['batch_execution_id']
        batch_success = req_body.get('batch_success', False)
        error_message = req_body.get('error_message')
        
        final_status = "Completed" if batch_success else "Failed"
        
        # Update batch with final status
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                status = %s,
                end_time = %s,
                error_message = %s,
                last_updated_at = %s
            WHERE batch_execution_id = %s
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    final_status,
                    datetime.now(),
                    error_message,
                    datetime.now(),
                    batch_execution_id
                ))
            conn.commit()

        logging.info(f"Finalized batch {batch_execution_id} with status: {final_status}")

        return func.HttpResponse(
            json.dumps({
                "status": "finalized",
                "batch_execution_id": batch_execution_id,
                "final_status": final_status,
                "batch_success": batch_success
            }),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error finalizing batch: {str(e)}")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "message": f"Failed to finalize batch: {str(e)}"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )
    

# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    # server_hostname = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
    # http_path =os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")
    # token = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")
    logging.debug("Establishing connection to Databricks SQL Warehouse")
    server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
    http_path = SYNEXYS_DATABRICKS_HTTP_PATH
    token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

    logging.debug(f"Connecting to Databricks at {server_hostname} with HTTP Path {http_path}")
    return sql.connect(server_hostname=server_hostname, http_path=http_path, access_token=token)

