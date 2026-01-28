from fastapi import APIRouter, Request, HTTPException
import logging
import json
from app.services.qdrant_service import QdrantService
from app.core.config import settings

logger = logging.getLogger(__name__)

router = APIRouter()
qdrant_service = QdrantService()

@router.post("/webhook")
async def vapi_webhook(request: Request):
    """
    Handle webhooks from Vapi.
    Currently handles:
    1. function-call: For querying the knowledge base.
    """
    try:
        payload = await request.json()
        message = payload.get("message", {})
        msg_type = message.get("type")

        logger.info(f"Received Vapi Webhook: {msg_type}")

        if msg_type == "function-call":
            function_call = message.get("functionCall") or message.get("call") # Vapi payload can vary slightly by version
            if not function_call:
                 # Fallback for nested structure in some docs
                 function_call = message.get("toolCalls", [{}])[0]
            
            if not function_call:
                logger.warning("No function call found in payload")
                return {}

            tool_name = function_call.get("name")
            tool_call_id = function_call.get("id")
            
            # Extract arguments
            try:
                args = function_call.get("parameters") 
                if isinstance(args, str):
                    args = json.loads(args)
            except Exception as e:
                logger.error(f"Failed to parse arguments: {e}")
                args = {}

            logger.info(f"Processing Tool Call: {tool_name} (ID: {tool_call_id})")

            if tool_name == "queryKnowledgeBase":
                query = args.get("query")
                if query:
                    results = await qdrant_service.search(query)
                    response_text = "\n".join(results) if results else "No relevant information found in the knowledge base."
                    
                    # Return result in Vapi format
                    return {
                        "results": [
                            {
                                "toolCallId": tool_call_id,
                                "result": response_text
                            }
                        ]
                    }
                else:
                    return {
                         "results": [
                            {
                                "toolCallId": tool_call_id,
                                "result": "Error: No query provided."
                            }
                        ]
                    }
        
        # Determine if we need to return something for other events
        # Vapi expects 200 OK for status updates.
        return {"status": "ok"}

    except Exception as e:
        logger.error(f"Error handling vapi webhook: {e}")
        raise HTTPException(status_code=500, detail=str(e))
