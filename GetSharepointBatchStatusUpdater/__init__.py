import azure.functions as func
import logging
import json
from datetime import datetime
import databricks.sql as sql



ENVIRONMENT = 'dev'
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = 'adb-2702793180102599.19.azuredatabricks.net'
SYNEXYS_DATABRICKS_ACCESS_TOKEN = 'dapiaab2025d5b525ac13cbe25448bb2c03b-3'
SYNEXYS_DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/87c4789c76dbf319'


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
    """Enhanced BatchStatusUpdater with support for layer-aware processing"""
    try:
        req_body = req.get_json()
        action = req_body.get('action')
        
        logging.info(f"BatchStatusUpdater received action: {action}")
        
        if action == 'update_layer_results':  # NEW: For layer-specific updates
            return update_layer_results(req_body)
        elif action == 'finalize_batch':
            return finalize_batch(req_body)
        elif action == 'update_workflow_status':
            return update_workflow_status_endpoint(req_body)
        else:
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["update_layer_results", "finalize_batch", "update_workflow_status"],
                    "received_action": action
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except Exception as e:
        logging.error(f"Error in BatchStatusUpdater: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_status_update_error",
                "message": str(e)
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def update_layer_results(req_body: dict) -> func.HttpResponse:
    """NEW: Update layer-specific results for better tracking and reporting"""
    try:
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer')
        layer_index = req_body.get('layer_index', 0)
        monitoring_summary = req_body.get('monitoring_summary', {})
        workflow_statuses = req_body.get('workflow_statuses', [])
        
        if not batch_execution_id:
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Updating layer results for batch {batch_execution_id}, layer: {layer}")

        # Update batch execution log with layer-specific metrics
        update_batch_execution_with_layer_metrics(
            batch_execution_id=batch_execution_id,
            layer=layer,
            layer_index=layer_index,
            monitoring_summary=monitoring_summary
        )

        # Process individual workflow status updates
        workflow_updates = []
        for workflow_status in workflow_statuses:
            if workflow_status.get('is_complete', False):
                try:
                    update_individual_workflow_status(
                        workflow_execution_id=workflow_status['workflow_execution_id'],
                        status=workflow_status['status'],
                        success=workflow_status.get('success', False),
                        error_message=workflow_status.get('error_message'),
                        databricks_error_code=workflow_status.get('databricks_error_code')
                    )
                    workflow_updates.append({
                        'workflow_name': workflow_status['workflow_name'],
                        'status': 'updated',
                        'final_status': workflow_status['status']
                    })
                except Exception as e:
                    logging.error(f"Failed to update workflow {workflow_status['workflow_name']}: {str(e)}")
                    workflow_updates.append({
                        'workflow_name': workflow_status['workflow_name'],
                        'status': 'update_failed',
                        'error': str(e)
                    })

        response_data = {
            "status": "completed",
            "action": "update_layer_results",
            "batch_execution_id": batch_execution_id,
            "layer": layer,
            "layer_index": layer_index,
            "layer_metrics": monitoring_summary,
            "workflow_updates": workflow_updates,
            "update_timestamp": datetime.now().isoformat()
        }

        logging.info(f"Successfully updated layer results for {layer}: "
                    f"{monitoring_summary.get('completed_count', 0)} completed, "
                    f"{monitoring_summary.get('failed_count', 0)} failed")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error updating layer results: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "layer_update_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "layer": req_body.get('layer', 'Unknown')
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def finalize_batch(req_body: dict) -> func.HttpResponse:
    """Enhanced batch finalization with comprehensive reporting"""
    try:
        batch_execution_id = req_body.get('batch_execution_id')
        batch_success = req_body.get('batch_success', False)
        error_message = req_body.get('error_message')
        failed_layer = req_body.get('failed_layer')
        total_workflows_processed = req_body.get('total_workflows_processed', 0)
        
        if not batch_execution_id:
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        logging.info(f"Finalizing batch {batch_execution_id}: {'SUCCESS' if batch_success else 'FAILED'}")

        # Get final batch statistics
        batch_stats = get_final_batch_statistics(batch_execution_id)

        # Update batch execution log with final status
        finalize_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Success" if batch_success else "Failed",
            error_message=error_message,
            failed_layer=failed_layer,
            batch_stats=batch_stats
        )

        response_data = {
            "status": "finalized",
            "batch_execution_id": batch_execution_id,
            "batch_success": batch_success,
            "final_statistics": batch_stats,
            "finalization_timestamp": datetime.now().isoformat()
        }

        if not batch_success:
            response_data.update({
                "error_message": error_message,
                "failed_layer": failed_layer
            })

        logging.info(f"Batch {batch_execution_id} finalized with status: {'SUCCESS' if batch_success else 'FAILED'}")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        logging.error(f"Error finalizing batch: {str(e)}", exc_info=True)
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_finalization_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown')
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )

def update_batch_execution_with_layer_metrics(
    batch_execution_id: str,
    layer: str,
    layer_index: int,
    monitoring_summary: dict
) -> None:
    """Update batch execution log with layer-specific metrics"""
    try:
        # Update batch execution log with layer completion details
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                last_updated_at = ?,
                current_layer = ?,
                current_layer_index = ?
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    datetime.now(),
                    layer,
                    layer_index,
                    batch_execution_id
                ))
                conn.commit()
                
        logging.debug(f"Updated batch execution log with layer {layer} metrics")
        
    except Exception as e:
        logging.error(f"Failed to update batch execution with layer metrics: {str(e)}")
        raise

def update_individual_workflow_status(
    workflow_execution_id: str,
    status: str,
    success: bool,
    error_message: str = None,
    databricks_error_code: str = None
) -> None:
    """Update individual workflow status in the database"""
    try:
        update_query = """
            UPDATE beliv_prd.synexis.workflow_execution_log 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                databricks_error_code = ?,
                last_updated_at = ?
            WHERE workflow_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    status,
                    datetime.now() if success or error_message else None,
                    error_message,
                    databricks_error_code,
                    datetime.now(),
                    workflow_execution_id
                ))
                conn.commit()
                
        logging.debug(f"Updated individual workflow status for {workflow_execution_id}: {status}")
        
    except Exception as e:
        logging.error(f"Failed to update individual workflow status: {str(e)}")
        raise

def get_final_batch_statistics(batch_execution_id: str) -> dict:
    """Get comprehensive final statistics for the batch"""
    try:
        query = """
            SELECT 
                COUNT(*) as total_workflows,
                SUM(CASE WHEN status = 'Success' THEN 1 ELSE 0 END) as successful_workflows,
                SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) as failed_workflows,
                SUM(CASE WHEN status = 'Skipped' THEN 1 ELSE 0 END) as skipped_workflows,
                SUM(CASE WHEN status = 'Running' THEN 1 ELSE 0 END) as still_running_workflows,
                MIN(start_time) as batch_start_time,
                MAX(COALESCE(end_time, last_updated_at)) as batch_end_time
            FROM beliv_prd.synexis.workflow_execution_log 
            WHERE batch_execution_id = ?
        """
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, (batch_execution_id,))
                row = cursor.fetchone()
                
                if row:
                    total, successful, failed, skipped, running, start_time, end_time = row
                    
                    # Calculate duration if both times are available
                    duration_minutes = None
                    if start_time and end_time:
                        duration = end_time - start_time
                        duration_minutes = duration.total_seconds() / 60
                    
                    return {
                        'total_workflows': total or 0,
                        'successful_workflows': successful or 0,
                        'failed_workflows': failed or 0,
                        'skipped_workflows': skipped or 0,
                        'still_running_workflows': running or 0,
                        'success_rate': (successful or 0) / (total or 1),
                        'completion_rate': ((successful or 0) + (skipped or 0) + (failed or 0)) / (total or 1),
                        'batch_start_time': start_time.isoformat() if start_time else None,
                        'batch_end_time': end_time.isoformat() if end_time else None,
                        'duration_minutes': round(duration_minutes, 2) if duration_minutes else None
                    }
                else:
                    return {
                        'total_workflows': 0,
                        'successful_workflows': 0,
                        'failed_workflows': 0,
                        'skipped_workflows': 0,
                        'still_running_workflows': 0,
                        'success_rate': 0,
                        'completion_rate': 0
                    }
                    
    except Exception as e:
        logging.error(f"Error getting final batch statistics: {str(e)}")
        return {
            'error': str(e),
            'total_workflows': 0,
            'successful_workflows': 0,
            'failed_workflows': 0,
            'skipped_workflows': 0,
            'still_running_workflows': 0,
            'success_rate': 0,
            'completion_rate': 0
        }

def finalize_batch_execution_log(
    batch_execution_id: str,
    status: str,
    error_message: str = None,
    failed_layer: str = None,
    batch_stats: dict = None
) -> None:
    """Enhanced batch finalization with comprehensive logging"""
    try:
        update_query = """
            UPDATE beliv_prd.synexis.batch_execution_log 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                failed_layer = ?,
                successful_workflows = ?,
                failed_workflows = ?,
                skipped_workflows = ?,
                total_workflows = ?,
                success_rate = ?,
                last_updated_at = ?
            WHERE batch_execution_id = ?
        """
        
        stats = batch_stats or {}
        
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(update_query, (
                    status,
                    datetime.now(),
                    error_message,
                    failed_layer,
                    stats.get('successful_workflows', 0),
                    stats.get('failed_workflows', 0),
                    stats.get('skipped_workflows', 0),
                    stats.get('total_workflows', 0),
                    stats.get('success_rate', 0),
                    datetime.now(),
                    batch_execution_id
                ))
                conn.commit()
                
        logging.info(f"Finalized batch execution log for {batch_execution_id}: {status}")
        
    except Exception as e:
        logging.error(f"Failed to finalize batch execution log: {str(e)}")
        raise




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
                successful_workflows = successful_workflows + ?,
                failed_workflows = failed_workflows + ?,
                skipped_workflows = skipped_workflows + ?,
                last_updated_at = ?
            WHERE batch_execution_id = ?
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
                status = ?,
                end_time = ?,
                error_message = ?,
                last_updated_at = ?
            WHERE batch_execution_id = ?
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

