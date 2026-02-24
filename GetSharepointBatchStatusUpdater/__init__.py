import azure.functions as func
import logging
import json
import datetime
from zoneinfo import ZoneInfo
import databricks.sql as sql
import traceback
import time
import os
from .sendemail import SendEmail
from typing import List, Dict, Optional, Any
import requests



# Constants

ENVIRONMENT = os.getenv("ENVIRONMENT", "dev").lower()
DB_SCHEMA = f"beliv_{ENVIRONMENT}.synexis"
BATCH_EXECUTION_LOG = f"{DB_SCHEMA}.batch_execution_log"
WORKFLOW_EXECUTION_LOG = f"{DB_SCHEMA}.workflow_execution_log"
V_RESOLVED_PARAMS = f"{DB_SCHEMA}.v_resolved_params"
BATCH_CONFIG_TABLE = f"{DB_SCHEMA}.batch_config"
SYNEXYS_DATABRICKS_SERVER_HOSTNAME = os.environ.get("SYNEXYS_DATABRICKS_SERVER_HOSTNAME")
SYNEXYS_DATABRICKS_ACCESS_TOKEN = os.environ.get("SYNEXYS_DATABRICKS_ACCESS_TOKEN")
SYNEXYS_DATABRICKS_HTTP_PATH = os.environ.get("SYNEXYS_DATABRICKS_HTTP_PATH")

CLIENT_ID_APPLICATION = os.getenv("CLIENT_ID_APPLICATION")
CLIENT_SECRET_APPLICATION = os.getenv("CLIENT_SECRET_APPLICATION")
TENANT_ID_APPLICATION = os.getenv("TENANT_ID_APPLICATION")
EMAIL_DESTINATIONS =  f"{DB_SCHEMA}.destinatarios_email"


GET_EMAIL_RECIPIENTS_SQL = f"""
SELECT recipients
FROM {EMAIL_DESTINATIONS}
WHERE upper(trim(pipeline_name)) = ?
  AND event = ?
"""

# --------------------------- Time Utilities ---------------------------
def get_gt_tz_now() -> datetime.datetime:
    """
    Returns current datetime in Guatemala timezone (tz removed for DB safety)
    """
    GT_TZ = ZoneInfo("America/Guatemala")
    return datetime.datetime.now(GT_TZ).replace(tzinfo=None)


# --------------------------- Retry Helper ---------------------------

def execute_with_retry(cursor, sql_text, params=(), retries=3, wait=2):
    for attempt in range(retries):
        try:
            cursor.execute(sql_text, params)
            return
        except Exception as e:
            if attempt < retries - 1 and (
                "DELTA_METADATA_CHANGED" in str(e)
                or "ConcurrentAppendException" in str(e)
            ):
                logging.warning(f"Retrying SQL ({attempt+1}/{retries})")
                time.sleep(wait)
            else:
                raise



class BatchExecutionContext:
    current_batch: Optional[Dict] = None

# ✅ ONE shared instance for the module
batch_context = BatchExecutionContext()


def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    Enhanced BatchStatusUpdater with database schema compatibility
    FIXED: All database operations now use only existing columns
    """
    request_start_time = time.time()

    try:
        req_body = req.get_json()
        action = req_body.get('action')

        logging.info("=" * 80)
        logging.info("🔄 BATCH STATUS UPDATER - REQUEST STARTED")
        logging.info(f"📅 Request timestamp: {get_gt_tz_now().isoformat()}")
        logging.info(f"🎯 Action requested: {action}")
        logging.info(f"📋 Request body preview:")


        # Log request body with size limits to avoid huge logs
        for key, value in req_body.items():
            value_type = type(value).__name__
            if isinstance(value, (dict, list)):
                value_preview = f"{value_type} with {len(value)} items"
            else:
                value_preview = str(value)[:100] + "..." if len(str(value)) > 100 else str(value)
            logging.info(f"   📌 {key} ({value_type}): {value_preview}")

        if action == 'update_layer_results':
            logging.info("🔧 Processing update_layer_results action")
            return update_layer_results(req_body)
        elif action == 'finalize_batch':
            logging.info("🏁 Processing finalize_batch action")
            return finalize_batch(req_body)
        elif action == 'update_workflow_status':
            logging.info("📝 Processing update_workflow_status action")
            return update_workflow_status_endpoint(req_body)
        else:
            logging.error(f"❌ Invalid action received: {action}")
            return func.HttpResponse(
                json.dumps({
                    "error": "Invalid action",
                    "valid_actions": ["update_layer_results", "finalize_batch", "update_workflow_status"],
                    "received_action": action,
                    "error_type": "invalid_action"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

    except ValueError as ve:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ Request validation error: {str(ve)}")
        logging.error(f"📊 Request processing time: {processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "validation_error",
                "message": f"Invalid request format: {str(ve)}",
                "processing_time": f"{processing_time:.3f}s"
            }),
            status_code=400,
            headers={"Content-Type": "application/json"}
        )
    except Exception as e:
        processing_time = time.time() - request_start_time
        logging.error(f"❌ Unexpected error in BatchStatusUpdater: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Request processing time: {processing_time:.3f}s")
        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_status_update_error",
                "message": "An internal error occurred during batch status update",
                "processing_time": f"{processing_time:.3f}s"
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )
    finally:
        processing_time = time.time() - request_start_time
        logging.info(f"📊 Total request processing time: {processing_time:.3f}s")
        logging.info("🏁 BATCH STATUS UPDATER - REQUEST COMPLETED")
        logging.info("=" * 80)

def get_batch_config_by_execution_id(
    batch_execution_id: str
) -> Optional[Dict]:
    try:
        logging.info(f"🔍 FETCHING BATCH CONFIG FOR EXECUTION ID: {batch_execution_id}")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:

                batch_config_query = f"""
                                SELECT 
                                    be.batch_execution_id,
                                    be.batch_name,
                                    bc.batch_id
                                FROM {BATCH_EXECUTION_LOG} be
                                JOIN {BATCH_CONFIG_TABLE} bc
                                  ON LOWER(TRIM(be.batch_name)) = LOWER(TRIM(bc.batch_name))
                                WHERE be.batch_execution_id = ?
                         """

                cursor.execute(batch_config_query, (batch_execution_id,))
                row = cursor.fetchone()

                if not row:
                    logging.warning(
                        f"⚠️ No batch configuration found for execution ID {batch_execution_id}"
                    )
                    return None

                batch_config = {
                    'batch_execution_id': row[0],
                    'batch_name': row[1],
                    'batch_id': row[2]
                }

                logging.info(
                    f"🎯 Retrieved batch config: {batch_config['batch_execution_id']} "
                    f"({batch_config['batch_name']})"
                )

                return batch_config

    except Exception as e:
        logging.error(
            f"❌ Error fetching batch config for execution ID {batch_execution_id}: {str(e)}"
        )
        raise BatchSchedulerError(
            f"Failed to fetch batch config for execution ID {batch_execution_id}: {str(e)}"
        )


def update_layer_results(req_body: dict) -> func.HttpResponse:
    """
    ENHANCED: Update layer-specific results with proper database schema handling
    This function is called by Logic App after monitoring each layer
    """
    operation_start_time = time.time()

    try:
        # Extract and validate required parameters
        batch_execution_id = req_body.get('batch_execution_id')
        layer = req_body.get('layer')
        layer_index = req_body.get('layer_index', 0)
        monitoring_summary = req_body.get('monitoring_summary', {})
        workflow_statuses = req_body.get('workflow_statuses', [])

        logging.info("📊 UPDATING LAYER RESULTS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🔢 Layer Index: {layer_index}")
        logging.info(f"   📈 Monitoring Summary: {monitoring_summary}")
        logging.info(f"   📋 Workflow Statuses Count: {len(workflow_statuses)}")

        if not batch_execution_id:
            logging.error("❌ Missing required parameter: batch_execution_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter",
                    "required_parameters": ["batch_execution_id"]
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # FIXED: Validate batch_execution_id format
        logging.info(f"🔧 Validating batch_execution_id format: {batch_execution_id}")
        if not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")

        # FIXED: Update batch execution log with layer-specific metrics (using existing columns only)
        logging.info("📝 Updating batch execution log with layer metrics")
        update_batch_execution_with_layer_metrics(
            batch_execution_id=batch_execution_id,
            layer=layer,
            layer_index=layer_index,
            monitoring_summary=monitoring_summary
        )

        # Process individual workflow status updates
        logging.info(f"🔄 Processing {len(workflow_statuses)} workflow status updates")
        workflow_updates = []
        successful_updates = 0
        failed_updates = 0

        for i, workflow_status in enumerate(workflow_statuses, 1):
            workflow_name = workflow_status.get('workflow_name', 'Unknown')
            workflow_execution_id = workflow_status.get('workflow_execution_id')

            logging.info(f"   📝 Processing workflow {i}/{len(workflow_statuses)}: {workflow_name}")
            logging.info(f"      🆔 Workflow Execution ID: {workflow_execution_id}")
            logging.info(f"      📊 Status: {workflow_status.get('status')}")
            logging.info(f"      🏁 Is Complete: {workflow_status.get('is_complete')}")

            if workflow_status.get('is_complete', False):
                try:
                    # Use workflow_execution_id for database operations
                    update_individual_workflow_status(
                        workflow_execution_id=workflow_execution_id,
                        status=workflow_status['status'],
                        success=workflow_status.get('success', False),
                        error_message=workflow_status.get('error_message')
                    )
                    workflow_updates.append({
                        'workflow_name': workflow_name,
                        'workflow_execution_id': workflow_execution_id,
                        'status': 'updated',
                        'final_status': workflow_status['status']
                    })
                    successful_updates += 1
                    logging.info(f"      ✅ Successfully updated workflow status")

                except Exception as e:
                    error_msg = f"Failed to update workflow {workflow_name}: {str(e)}"
                    logging.error(f"      ❌ {error_msg}")
                    logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
                    workflow_updates.append({
                        'workflow_name': workflow_name,
                        'workflow_execution_id': workflow_execution_id,
                        'status': 'update_failed',
                        'error': str(e)
                    })
                    failed_updates += 1
            else:
                logging.info(f"      ⏸️  Workflow not complete - skipping status update")

        # Enhanced response with comprehensive metadata
        operation_time = time.time() - operation_start_time

        response_data = {
            "status": "completed",
            "action": "update_layer_results",
            "batch_execution_id": batch_execution_id,
            "layer": layer,
            "layer_index": layer_index,
            "layer_metrics": monitoring_summary,
            "workflow_updates": workflow_updates,
            "update_summary": {
                "total_workflows": len(workflow_statuses),
                "successful_updates": successful_updates,
                "failed_updates": failed_updates
            },
            "update_timestamp": get_gt_tz_now().isoformat(),
            "processing_time_seconds": operation_time
        }

        logging.info(f"✅ Successfully updated layer results for {layer}:")
        logging.info(f"   📈 Completed workflows: {monitoring_summary.get('completed_count', 0)}")
        logging.info(f"   ❌ Failed workflows: {monitoring_summary.get('failed_count', 0)}")
        logging.info(f"   📝 Successful updates: {successful_updates}")
        logging.info(f"   ⚠️  Failed updates: {failed_updates}")
        logging.info(f"   ⚡ Processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error updating layer results: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "layer_update_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "layer": req_body.get('layer', 'Unknown'),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def finalize_batch(req_body: dict) -> func.HttpResponse:
    """
    FIXED: Finalize batch execution with proper database schema compatibility
    This function is called by Logic App at the end of batch processing
    """
    operation_start_time = time.time()

    try:
        # Extract and validate parameters
        batch_execution_id = req_body.get('batch_execution_id')
        batch_success = req_body.get('batch_success', False)
        error_message = req_body.get('error_message')
        failed_layer = req_body.get('failed_layer')  # We'll include this in error_message instead
        completion_time = req_body.get('completion_time')
        failure_time = req_body.get('failure_time')

        batch_context.current_batch = get_batch_config_by_execution_id(batch_execution_id)

        logging.info("🏁 FINALIZING BATCH EXECUTION")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   ✅ Batch Success: {batch_success}")
        logging.info(f"   🏷️  Failed Layer: {failed_layer}")
        logging.info(f"   💬 Error Message: {error_message}")

        if not batch_execution_id:
            logging.error("❌ Missing required parameter: batch_execution_id")
            return func.HttpResponse(
                json.dumps({
                    "error": "batch_execution_id is required",
                    "error_type": "missing_parameter"
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # FIXED: Validate batch_execution_id format
        if not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")

        # Get comprehensive final batch statistics
        logging.info("📊 Retrieving final batch statistics")
        batch_stats = get_final_batch_statistics(batch_execution_id)

        logging.info("📈 Final Batch Statistics:")
        for key, value in batch_stats.items():
            logging.info(f"   📌 {key}: {value}")

        # FIXED: Update batch execution log with final status (no failed_layer column)
        logging.info("📝 Updating batch execution log with final status")

        # Create enhanced error message that includes layer information
        enhanced_error_message = error_message
        if failed_layer and error_message:
            enhanced_error_message = f"Layer '{failed_layer}' failed: {error_message}"
        elif failed_layer and not error_message:
            enhanced_error_message = f"Batch failed at layer: {failed_layer}"
        elif not enhanced_error_message and not batch_success:
            enhanced_error_message = "Batch execution failed"

        logging.info(f"   💬 Enhanced Error Message: {enhanced_error_message}")

        finalize_batch_execution_log(
            batch_execution_id=batch_execution_id,
            status="Success" if batch_success else "Failed",
            error_message=enhanced_error_message,  # Include layer info in error message
            batch_stats=batch_stats
        )

        # Enhanced response with comprehensive reporting
        operation_time = time.time() - operation_start_time

        response_data = {
            "status": "finalized",
            "action": "finalize_batch",
            "batch_execution_id": batch_execution_id,
            "batch_success": batch_success,
            "final_statistics": batch_stats,
            "finalization_timestamp": get_gt_tz_now().isoformat(),
            "processing_time_seconds": operation_time
        }

        if not batch_success:
            response_data.update({
                "error_message": enhanced_error_message,
                "failed_layer": failed_layer,  # Keep for Logic App compatibility
                "failure_time": failure_time
            })
        else:
            response_data.update({
                "completion_time": completion_time
            })

        status_text = 'SUCCESS' if batch_success else 'FAILED'
        logging.info(f"✅ Batch {batch_execution_id} finalized with status: {status_text}")

        # Log final statistics summary
        total_workflows = batch_stats.get('total_workflows', 0)
        successful_workflows = batch_stats.get('successful_workflows', 0)
        failed_workflows = batch_stats.get('failed_workflows', 0)

        logging.info(f"📊 FINAL BATCH SUMMARY:")
        logging.info(f"   📈 Total Workflows: {total_workflows}")
        logging.info(f"   ✅ Successful: {successful_workflows}")
        logging.info(f"   ❌ Failed: {failed_workflows}")
        logging.info(f"   ⚡ Processing time: {operation_time:.3f}s")

        if batch_success:
            send_notification("success", "Batch Completed Successfully")
        else:
            send_notification("failure", "Batch has Failed")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error finalizing batch: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")
        send_notification("failure", "Batch has Failed")

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "batch_finalization_error",
                "message": str(e),
                "batch_execution_id": req_body.get('batch_execution_id', 'Unknown'),
                "processing_time_seconds": operation_time
            }),
            status_code=500,
            headers={"Content-Type": "application/json"}
        )


def update_workflow_status_endpoint(req_body: dict) -> func.HttpResponse:
    """
    Handle individual workflow status updates with enhanced logging
    """
    operation_start_time = time.time()

    try:
        workflow_execution_id = req_body.get('workflow_execution_id')
        status = req_body.get('status')
        success = req_body.get('success', False)
        error_message = req_body.get('error_message')

        logging.info("📝 UPDATING INDIVIDUAL WORKFLOW STATUS")
        logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
        logging.info(f"   📊 Status: {status}")
        logging.info(f"   ✅ Success: {success}")
        logging.info(f"   💬 Error Message: {error_message}")

        if not workflow_execution_id or not status:
            logging.error("❌ Missing required parameters")
            return func.HttpResponse(
                json.dumps({
                    "error": "workflow_execution_id and status are required",
                    "error_type": "missing_parameters",
                    "required_parameters": ["workflow_execution_id", "status"]
                }),
                status_code=400,
                headers={"Content-Type": "application/json"}
            )

        # Update the workflow status
        update_individual_workflow_status(
            workflow_execution_id=workflow_execution_id,
            status=status,
            success=success,
            error_message=error_message
        )

        operation_time = time.time() - operation_start_time

        response_data = {
            "status": "updated",
            "action": "update_workflow_status",
            "workflow_execution_id": workflow_execution_id,
            "new_status": status,
            "update_timestamp": get_gt_tz_now().isoformat(),
            "processing_time_seconds": operation_time
        }

        logging.info(f"✅ Successfully updated workflow status for {workflow_execution_id}")
        logging.info(f"   ⚡ Processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps(response_data),
            status_code=200,
            headers={"Content-Type": "application/json"}
        )

    except Exception as e:
        operation_time = time.time() - operation_start_time
        logging.error(f"❌ Error updating workflow status: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        logging.error(f"📊 Operation processing time: {operation_time:.3f}s")

        return func.HttpResponse(
            json.dumps({
                "status": "error",
                "error_type": "workflow_status_update_error",
                "message": str(e),
                "workflow_execution_id": req_body.get('workflow_execution_id', 'Unknown'),
                "processing_time_seconds": operation_time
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
    """
    FIXED: Update batch execution log with layer-specific metrics using existing columns only
    This function now only uses columns that exist in the database schema
    """
    db_start_time = time.time()

    try:
        logging.info(f"📝 UPDATING BATCH EXECUTION WITH LAYER METRICS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   🏷️  Layer: {layer}")
        logging.info(f"   🔢 Layer Index: {layer_index}")

        # Validate batch_execution_id format
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            raise ValueError(f"Invalid batch_execution_id format: {batch_execution_id}")

        # Extract metrics from monitoring summary
        completed_count = monitoring_summary.get('completed_count', 0)
        failed_count = monitoring_summary.get('failed_count', 0)
        running_count = monitoring_summary.get('running_count', 0)
        total_count = monitoring_summary.get('total_workflows', 0)

        logging.info(f"   📊 Layer Metrics:")
        logging.info(f"      ✅ Completed: {completed_count}")
        logging.info(f"      ❌ Failed: {failed_count}")
        logging.info(f"      🔄 Running: {running_count}")
        logging.info(f"      📈 Total: {total_count}")

        # FIXED: Only update existing columns - remove current_layer and current_layer_index references
        # Based on error message, available columns are: batch_name, end_time, failed_workflows, start_time, error_message
        # We'll store layer progress information in the error_message field as a JSON structure

        # Create layer progress information to store in error_message
        layer_progress = {
            "current_layer": layer,
            "layer_index": layer_index,
            "layer_metrics": {
                "completed": completed_count,
                "failed": failed_count,
                "running": running_count,
                "total": total_count
            },
            "last_updated": get_gt_tz_now().isoformat()
        }

        # Check if there's an existing error message to preserve
        check_query = f"""
            SELECT error_message 
            FROM {BATCH_EXECUTION_LOG} 
            WHERE batch_execution_id = ?
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(check_query, (batch_execution_id,))
                existing_record = cursor.fetchone()

                existing_error_message = None
                if existing_record and existing_record[0]:
                    existing_error_message = existing_record[0]
                    logging.info(f"   📋 Existing error message: {existing_error_message}")

                # Create new error message that includes layer progress
                if existing_error_message and not existing_error_message.startswith('{"current_layer"'):
                    # Preserve original error message and add layer progress
                    combined_message = f"Layer Progress: {json.dumps(layer_progress)} | Original Error: {existing_error_message}"
                else:
                    # Just update with layer progress
                    combined_message = json.dumps(layer_progress)

                logging.info(f"   💬 Combined error message length: {len(combined_message)}")

                # FIXED: Update using only existing columns
                update_query = f"""
                    UPDATE {BATCH_EXECUTION_LOG}
                    SET error_message = ?
                    WHERE batch_execution_id = ?
                """

                update_start_time = time.time()
                cursor.execute(update_query, (
                    combined_message,
                    batch_execution_id
                ))
                update_time = time.time() - update_start_time
                rows_affected = cursor.rowcount
                conn.commit()

                db_time = time.time() - db_start_time

                logging.info(f"✅ Updated batch execution log in {update_time:.3f}s")
                logging.info(f"   📊 Rows affected: {rows_affected}")
                logging.info(f"   ⚡ Total DB operation time: {db_time:.3f}s")

                if rows_affected == 0:
                    logging.warning(f"⚠️  No rows updated - batch_execution_id may not exist: {batch_execution_id}")

    except Exception as e:
        db_time = time.time() - db_start_time
        logging.error(f"❌ Failed to update batch execution with layer metrics: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   🏷️  Layer: {layer}")
        logging.error(f"   📊 DB operation time: {db_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise


def update_individual_workflow_status(
        workflow_execution_id: str,
        status: str,
        success: bool,
        error_message: str = None,
        max_attempts: int = 5,
        base_sleep: int = 2
) -> None:
    """
    Update individual workflow status with retry logic for concurrent append conflicts
    """
    db_start_time = time.time()
    attempt = 1

    while True:
        try:
            logging.info(f"📝 UPDATING INDIVIDUAL WORKFLOW STATUS (Attempt {attempt})")
            logging.info(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
            logging.info(f"   📊 Status: {status}")
            logging.info(f"   ✅ Success: {success}")

            if not workflow_execution_id:
                raise ValueError("workflow_execution_id is required")

            # Determine end_time
            end_time = get_gt_tz_now() if success or error_message else None
            logging.info(f"   ⏰ End Time: {end_time}")

            if error_message:
                logging.info(f"   💬 Error Message: {error_message}")

            update_query = f"""
                UPDATE {WORKFLOW_EXECUTION_LOG}
                SET
                    status = ?,
                    end_time = ?,
                    error_message = ?,
                    last_updated_at = ?
                WHERE workflow_execution_id = ?
            """

            with get_db_connection() as conn:
                with conn.cursor() as cursor:
                    update_start_time = time.time()
                    cursor.execute(
                        update_query,
                        (
                            status,
                            end_time,
                            error_message,
                            get_gt_tz_now(),
                            workflow_execution_id
                        )
                    )
                    rows_affected = cursor.rowcount
                    conn.commit()

            update_time = time.time() - update_start_time
            total_db_time = time.time() - db_start_time

            logging.info(f"✅ Updated workflow status in {update_time:.3f}s")
            logging.info(f"   📊 Rows affected: {rows_affected}")
            logging.info(f"   ⚡ Total DB operation time: {total_db_time:.3f}s")

            if rows_affected == 0:
                logging.warning(
                    f"⚠️ No rows updated - workflow_execution_id may not exist: {workflow_execution_id}"
                )

            return  # success → exit retry loop

        except Exception as e:
            msg = str(e).lower()

            is_concurrent = (
                "concurrentappend" in msg
                or "concurrent" in msg
                or "files were added to the root of the table" in msg
            )

            if not is_concurrent or attempt >= max_attempts:
                db_time = time.time() - db_start_time
                logging.error("❌ Failed to update individual workflow status")
                logging.error(f"   🆔 Workflow Execution ID: {workflow_execution_id}")
                logging.error(f"   📊 Status: {status}")
                logging.error(f"   🔁 Attempts: {attempt}")
                logging.error(f"   📊 DB operation time: {db_time:.3f}s")
                logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
                raise

            sleep_for = base_sleep * (2 ** (attempt - 1))
            sleep_for += 0.1 * attempt  # jitter

            logging.warning(
                f"⚠️ Concurrent update detected. Retrying in {sleep_for:.2f}s "
                f"(attempt {attempt}/{max_attempts})"
            )

            time.sleep(sleep_for)
            attempt += 1



def get_final_batch_statistics(batch_execution_id: str) -> dict:
    """
    Get comprehensive final statistics for the batch with enhanced logging
    """
    stats_start_time = time.time()

    try:
        logging.info(f"📊 GETTING FINAL BATCH STATISTICS")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")

        # Validate batch_execution_id format
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            logging.warning(f"⚠️  Unexpected batch_execution_id format: {batch_execution_id}")
        query = f"""
            SELECT
                COUNT(*) as total_workflows,
                SUM(CASE WHEN status = 'Success' THEN 1 ELSE 0 END) as successful_workflows,
                SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) as failed_workflows,
                SUM(CASE WHEN status = 'Skipped' THEN 1 ELSE 0 END) as skipped_workflows,
                SUM(CASE WHEN status = 'Running' THEN 1 ELSE 0 END) as still_running_workflows,
                MIN(start_time) as batch_start_time,
                MAX(COALESCE(end_time, last_updated_at)) as batch_end_time
            FROM {WORKFLOW_EXECUTION_LOG}
            WHERE batch_execution_id = ?
        """

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                query_start_time = time.time()
                cursor.execute(query, (batch_execution_id,))
                query_time = time.time() - query_start_time
                row = cursor.fetchone()

                logging.info(f"   ⚡ Query executed in {query_time:.3f}s")

                if row:
                    total, successful, failed, skipped, running, start_time, end_time = row

                    logging.info(f"   📈 Raw Statistics:")
                    logging.info(f"      Total: {total}")
                    logging.info(f"      Successful: {successful}")
                    logging.info(f"      Failed: {failed}")
                    logging.info(f"      Skipped: {skipped}")
                    logging.info(f"      Still Running: {running}")

                    # Calculate duration if both times are available
                    duration_minutes = None
                    if start_time and end_time:
                        duration = end_time - start_time
                        duration_minutes = duration.total_seconds() / 60
                        logging.info(f"      Duration: {duration_minutes:.2f} minutes")

                    statistics = {
                        'total_workflows': total or 0,
                        'successful_workflows': successful or 0,
                        'failed_workflows': failed or 0,
                        'skipped_workflows': skipped or 0,
                        'still_running_workflows': running or 0,
                        'batch_start_time': start_time.isoformat() if start_time else None,
                        'batch_end_time': end_time.isoformat() if end_time else None,
                        'duration_minutes': round(duration_minutes, 2) if duration_minutes else None
                    }

                    stats_time = time.time() - stats_start_time
                    logging.info(f"✅ Successfully retrieved batch statistics in {stats_time:.3f}s")
                    return statistics
                else:
                    stats_time = time.time() - stats_start_time
                    logging.warning(f"⚠️  No workflow records found for batch_execution_id: {batch_execution_id}")
                    logging.info(f"   📊 Search completed in {stats_time:.3f}s")
                    return {
                        'total_workflows': 0,
                        'successful_workflows': 0,
                        'failed_workflows': 0,
                        'skipped_workflows': 0,
                        'still_running_workflows': 0,
                        'batch_start_time': None,
                        'batch_end_time': None,
                        'duration_minutes': None
                    }

    except Exception as e:
        stats_time = time.time() - stats_start_time
        logging.error(f"❌ Error getting final batch statistics: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   📊 Operation time: {stats_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        return {
            'error': str(e),
            'total_workflows': 0,
            'successful_workflows': 0,
            'failed_workflows': 0,
            'skipped_workflows': 0,
            'still_running_workflows': 0
        }


def finalize_batch_execution_log(
        batch_execution_id: str,
        status: str,
        error_message: str = None,
        batch_stats: dict = None
) -> None:
    """
    FIXED: Finalize batch execution log using existing database schema only
    Removed failed_layer column reference
    """
    db_start_time = time.time()

    try:
        logging.info(f"🏁 FINALIZING BATCH EXECUTION LOG")
        logging.info(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.info(f"   📊 Final Status: {status}")
        logging.info(f"   💬 Error Message: {error_message}")

        # Validate batch_execution_id format
        if not batch_execution_id or not batch_execution_id.startswith('BATCH_'):
            raise ValueError(f"Invalid batch_execution_id format: {batch_execution_id}")

        # FIXED: Only use existing columns - removed failed_layer reference
        # Based on error message, available columns are: batch_name, end_time, failed_workflows, start_time, error_message
        update_query = f"""
            UPDATE {BATCH_EXECUTION_LOG} 
            SET 
                status = ?,
                end_time = ?,
                error_message = ?,
                successful_workflows = ?,
                failed_workflows = ?,
                skipped_workflows = ?
            WHERE batch_execution_id = ?
        """

        stats = batch_stats or {}

        # Log the statistics being applied
        logging.info(f"   📈 Applying Statistics:")
        for key, value in stats.items():
            logging.info(f"      📌 {key}: {value}")

        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                update_start_time = time.time()
                cursor.execute(update_query, (
                    status,
                    get_gt_tz_now(),
                    error_message,  # This now includes layer information if applicable
                    stats.get('successful_workflows', 0),
                    stats.get('failed_workflows', 0),
                    stats.get('skipped_workflows', 0),
                    batch_execution_id
                ))
                update_time = time.time() - update_start_time
                rows_affected = cursor.rowcount
                conn.commit()

                db_time = time.time() - db_start_time

                logging.info(f"✅ Finalized batch execution log in {update_time:.3f}s")
                logging.info(f"   📊 Rows affected: {rows_affected}")
                logging.info(f"   ⚡ Total DB operation time: {db_time:.3f}s")

                if rows_affected == 0:
                    logging.warning(f"⚠️  No rows updated - batch_execution_id may not exist: {batch_execution_id}")

    except Exception as e:
        db_time = time.time() - db_start_time
        logging.error(f"❌ Failed to finalize batch execution log: {str(e)}")
        logging.error(f"   🆔 Batch Execution ID: {batch_execution_id}")
        logging.error(f"   📊 Status: {status}")
        logging.error(f"   📊 DB operation time: {db_time:.3f}s")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise



def send_notification( execution_status, message):
    logging.info("📧 Entered send_notification()")
    status_label = execution_status.upper()

    if not batch_context.current_batch:
        raise RuntimeError("current_batch is not set in BatchExecutionContext")

    batch_id = batch_context.current_batch.get("batch_id")
    batch_execution_id = batch_context.current_batch.get("batch_execution_id")
    batch_name = batch_context.current_batch.get("batch_name")
    time_now = get_gt_tz_now()
    env_upper = ENVIRONMENT.upper()

    event = "success" if execution_status == "success" else "failure"
    logging.info(f"📧 Notification event resolved as: {event}")

    if not batch_id:
        raise RuntimeError("batch_id not found in current_batch")

    subject_prefix = "SUCCESS" if execution_status == "success" else "FAILED"

    subject = f"{subject_prefix}:({env_upper}) - {batch_name}"

    body = f"""
    <h2>{batch_name}</h2>

    <p><b>Batch Name:</b> {batch_name}</p>
    <p><b>Batch Execution ID:</b> {batch_execution_id}</p>
    <p><b>Environment:</b> {env_upper}</p>
    <p><b>Execution Time:</b> {time_now} </p>
    <p><b>Status:</b> {status_label}</p>
    <br/>
    <p><b>Message:</b> {message}</p>
    <br/>
     <p>Thanks!</p>
    """

    # -------------------- Fetch recipients --------------------
    conn = None
    cursor = None
    recipients = None

    try:
        logging.info("📧 Fetching email recipients from DB")

        conn = get_db_connection()
        logging.info("📧 DB connection established for email recipients")

        cursor = conn.cursor()
        logging.info("📧 DB cursor created")



        logging.info(f"📧 Executing recipient query for event={event}")
        execute_with_retry(
            cursor,
            GET_EMAIL_RECIPIENTS_SQL,
            (batch_id.upper(),event)
        )

        rows = cursor.fetchall()
        logging.info(f"📧 Rows fetched for recipients: {len(rows)}")

        recipients = ";".join(
            r[0].strip()
            for r in rows
            if r and r[0] and r[0].strip()
        )
        logging.info(f"📧 Resolved recipients: {recipients}")

        if not recipients:
            logging.warning("⚠️ Recipient list is EMPTY")

    except Exception as e:
        logging.exception("❌ Failed while fetching email recipients")
        raise

    # -------------------- Send email --------------------
    try:
        logging.info("📧 Initializing SendEmail object")

        mail = SendEmail(
            tenant_email=TENANT_ID_APPLICATION,
            client_id=CLIENT_ID_APPLICATION,
            client_secret=CLIENT_SECRET_APPLICATION,
            recipients=recipients,
            subject=subject,
            body=body
        )

        logging.info("📧 Calling sendEmail()")
        mail.sendEmail()
        logging.info("✅ Email sent successfully")

    except Exception:
        logging.exception("❌ sendEmail() failed")
        raise


# --------------------------- Databricks DB Connection ---------------------------
def get_db_connection():
    """Enhanced database connection with performance logging"""
    connection_start_time = time.time()

    try:
        logging.debug("🔗 ESTABLISHING DATABASE CONNECTION")
        logging.debug(f"   🌐 Server: {SYNEXYS_DATABRICKS_SERVER_HOSTNAME}")
        logging.debug(f"   🛣️  Path: {SYNEXYS_DATABRICKS_HTTP_PATH}")

        server_hostname = SYNEXYS_DATABRICKS_SERVER_HOSTNAME
        http_path = SYNEXYS_DATABRICKS_HTTP_PATH
        token = SYNEXYS_DATABRICKS_ACCESS_TOKEN

        connection = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=token
        )

        connection_time = time.time() - connection_start_time
        logging.debug(f"✅ Database connection established in {connection_time:.3f}s")
        return connection

    except Exception as e:
        connection_time = time.time() - connection_start_time
        logging.error(f"❌ Failed to establish database connection in {connection_time:.3f}s: {str(e)}")
        logging.error(f"🔍 Full traceback: {traceback.format_exc()}")
        raise