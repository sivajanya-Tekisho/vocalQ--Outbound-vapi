import asyncio
import logging
import httpx
from datetime import datetime, timezone
from typing import List, Optional
from twilio.rest import Client
from app.core.config import settings
from app.core.supabase_client import supabase

logger = logging.getLogger(__name__)

class OutboundService:
    def __init__(self):
        self.client = Client(settings.TWILIO_ACCOUNT_SID, settings.TWILIO_AUTH_TOKEN)
        self.queue = asyncio.Queue()
        self.is_running = False
        self.current_call_sid = None

    async def add_to_queue(self, phone_numbers: List[str]):
        """Add a list of phone numbers to the outbound queue (DB backed)."""
        
        for number in phone_numbers:
            # 1. Check/Insert Contact
            try:
                res = supabase.table("contacts").select("id").eq("phone_number", number).execute()
                if res.data:
                    contact_id = res.data[0]['id']
                else:
                    # Create new contact
                    new_contact = {"phone_number": number, "name": "Unknown"} # Default name
                    res = supabase.table("contacts").insert(new_contact).execute()
                    if res.data:
                        contact_id = res.data[0]['id']
                    else:
                        logger.error(f"Failed to create contact for {number}")
                        continue
                
                # 2. Insert into Call Queue
                queue_item = {
                    "contact_id": contact_id,
                    "scheduled_time": datetime.now(timezone.utc).isoformat(),
                    "status": "pending",
                    "attempt_count": 0
                }
                supabase.table("call_queue").insert(queue_item).execute()
                logger.info(f"Added {number} (Contact: {contact_id}) to DB call_queue.")
                
            except Exception as e:
                logger.error(f"Error adding {number} to queue: {e}")
        
        if not self.is_running:
            asyncio.create_task(self.process_queue())

    async def check_eligibility(self, phone_number: str) -> bool:
        """Performed before calling a number."""
        # TODO: Implement real eligibility logic (e.g., check Supabase)
        logger.info(f"Checking eligibility for {phone_number}...")
        return True

    async def get_ngrok_url(self):
        """Try to fetch the active ngrok tunnel URL from local API."""
        try:
            import httpx
            async with httpx.AsyncClient() as client:
                response = await client.get("http://127.0.0.1:4040/api/tunnels")
                if response.status_code == 200:
                    data = response.json()
                    tunnels = data.get("tunnels", [])
                    for tunnel in tunnels:
                        if tunnel.get("proto") == "https":
                            return tunnel.get("public_url")
        except Exception as e:
            logger.warning(f"Could not fetch ngrok URL: {e}")
        return None

    async def process_queue(self):
        """DB-backed processing of the phone number queue with concurrency."""
        self.is_running = True
        logger.info(f"--- OUTBOUND QUEUE PROCESSOR STARTED (DB Mode) ---")
        logger.info(f"--- Max Concurrent Calls: {settings.MAX_CONCURRENT_CALLS} ---")
        
        from datetime import datetime, timezone, timedelta
        
        # Semaphore to control concurrency
        sem = asyncio.Semaphore(settings.MAX_CONCURRENT_CALLS)

        while True: # Infinite loop to poll DB
            try:
                # 0. Validate Env
                if not settings.TWILIO_PHONE_NUMBER:
                    logger.error("--- TWILIO_PHONE_NUMBER missing. Stopping processor. ---")
                    break

                # Check if we have slots available before polling DB
                if sem.locked():
                    await asyncio.sleep(0.5)
                    continue

                # 1. Fetch pending items
                now_iso = datetime.now(timezone.utc).isoformat()
                prospect = None
                
                # Fetch one pending item
                # IMPORTANT: In a concurrent environment, this simple fetch might lead to race conditions 
                # if multiple workers were running on different machines. 
                # Since we are single-process async, we just need to mark it as 'processing' immediately.
                # Ideally, use a stored procedure or "UPDATE ... RETURNING" for atomic fetch-and-lock.
                # Here we'll do a quick check-and-update.
                
                # Try pending
                res = supabase.table("call_queue").select("*, contacts(phone_number)").eq("status", "pending").limit(1).execute()
                if res.data:
                    prospect = res.data[0]
                else:
                    # Try retry_scheduled
                    res = supabase.table("call_queue").select("*, contacts(phone_number)").eq("status", "retry_scheduled").lte("next_retry_at", now_iso).limit(1).execute()
                    if res.data:
                        prospect = res.data[0]
                
                if not prospect:
                    await asyncio.sleep(2)
                    continue
                
                # We have a prospect
                queue_id = prospect['id']
                
                # Double-check status and lock it (optimistic locking)
                # Verify it's still pending/retry_scheduled
                check = supabase.table("call_queue").update({
                    "status": "calling", 
                    "last_call_at": datetime.now(timezone.utc).isoformat()
                }).eq("id", queue_id).in_("status", ["pending", "retry_scheduled"]).execute()

                if not check.data:
                    # Another process/task grabbed it or status changed
                    continue
                
                # Proceed to process in background
                await sem.acquire()
                asyncio.create_task(self.handle_call_lifecycle(prospect, sem))
                
                # Small delay to prevent hammering DB in tight loop
                await asyncio.sleep(0.1)

            except Exception as outer_e:
                logger.error(f"Queue Processor Critical Error: {outer_e}")
                await asyncio.sleep(5)

    async def handle_call_lifecycle(self, prospect: dict, sem: asyncio.Semaphore):
        """
        Encapsulates the full lifecycle of a single call:
        Trigger -> Monitor -> Update Result
        Releases semaphore when done.
        """
        from datetime import datetime, timezone, timedelta
        
        queue_id = prospect['id']
        contact = prospect.get('contacts')
        phone_number = contact.get('phone_number') if contact else None

        try:
            if not phone_number:
                logger.error(f"Queue item {queue_id} has no valid contact phone number.")
                supabase.table("call_queue").update({"status": "failed_final", "error_reason": "No phone number"}).eq("id", queue_id).execute()
                return

            logger.info(f"--- [OUTBOUND] Processing Queue ID: {queue_id} (Number: {phone_number}) ---")
            
            # VAPI Integration
            
            # Trigger Call via VAPI
            try:
                logger.info(f"--- [OUTBOUND] Calling {phone_number} via VAPI... ---")
                
                if not settings.VAPI_API_KEY:
                     raise ValueError("VAPI_API_KEY is missing")

                headers = {
                    "Authorization": f"Bearer {settings.VAPI_API_KEY}",
                    "Content-Type": "application/json"
                }

                async with httpx.AsyncClient() as client:
                    # 1. Resolve Assistant ID if not set
                    assistant_id = settings.VAPI_ASSISTANT_ID
                    if not assistant_id:
                        logger.info("VAPI_ASSISTANT_ID not set. Fetching list of assistants...")
                        resp = await client.get("https://api.vapi.ai/assistant", headers=headers)
                        if resp.status_code == 200:
                            assistants = resp.json()
                            if assistants:
                                assistant_id = assistants[0]['id']
                                logger.info(f"Using First Found Assistant ID: {assistant_id}")
                        else:
                            logger.warning(f"Failed to fetch assistants: {resp.text}")

                    if not assistant_id:
                        raise ValueError("No VAPI Assistant ID found. Please set VAPI_ASSISTANT_ID in .env or create an assistant in VAPI dashboard.")

                    # 2. Resolve Phone Number ID if not set
                    phone_number_id = settings.VAPI_PHONE_NUMBER_ID
                    if not phone_number_id:
                         # Try fetching phone numbers
                         logger.info("VAPI_PHONE_NUMBER_ID not set. Fetching list of phone numbers...")
                         resp = await client.get("https://api.vapi.ai/phone-number", headers=headers)
                         if resp.status_code == 200:
                            pns = resp.json()
                            if pns:
                                phone_number_id = pns[0]['id']
                                logger.info(f"Using First Found Phone Number ID: {phone_number_id}")
                    
                    # Prepare Payload
                    payload = {
                        "assistantId": assistant_id,
                        "customer": {
                            "number": phone_number
                        }
                    }
                    if phone_number_id:
                        payload["phoneNumberId"] = phone_number_id
                    else:
                        logger.warning("No Phone Number ID found. VAPI might fail if Assistant doesn't have a default number.")

                    # Execute Call
                    response = await client.post("https://api.vapi.ai/call", json=payload, headers=headers)
                    # response.raise_for_status() # Handle manually to capture text
                    if response.status_code not in [200, 201]:
                        raise Exception(f"VAPI API Error {response.status_code}: {response.text}")

                    call_data = response.json()
                    call_id = call_data.get("id")
                
                # Update DB with Call SID (using VAPI ID)
                supabase.table("call_queue").update({"call_sid": call_id}).eq("id", queue_id).execute()
                self.current_call_sid = call_id 

                # Monitor Call
                final_status = await self.wait_for_call_completion(call_id)
                
                # Handle Result
                if final_status == 'ended':
                    supabase.table("call_queue").update({"status": "answered"}).eq("id", queue_id).execute()
                else:
                    # Retry Logic
                    current_attempts = prospect.get("attempt_count", 0) + 1
                    max_attempts = prospect.get("max_attempts", 3)
                    
                    if current_attempts >= max_attempts:
                        supabase.table("call_queue").update({
                            "status": "failed_final", 
                            "attempt_count": current_attempts,
                            "error_reason": final_status
                        }).eq("id", queue_id).execute()
                    else:
                        # Schedule retry (e.g., 5 mins later)
                        next_retry = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()
                        supabase.table("call_queue").update({
                            "status": "retry_scheduled", 
                            "attempt_count": current_attempts,
                            "next_retry_at": next_retry,
                            "error_reason": final_status
                        }).eq("id", queue_id).execute()
                        logger.info(f"--- [OUTBOUND] Call {final_status}. Rescheduled for {next_retry} ---")

            except Exception as e:
                logger.error(f"VAPI Call Error: {e}")
                supabase.table("call_queue").update({"status": "failed_final", "error_reason": str(e)[:200]}).eq("id", queue_id).execute()
                
            logger.info(f"--- [OUTBOUND] Finished processing {queue_id}. ---")

        except Exception as e:
            logger.error(f"Error in call lifecycle task: {e}")
        finally:
            # ALWAYS release the semaphore
            sem.release()

    async def wait_for_call_completion(self, call_id: str):
        """Poll VAPI for call status until it is completed."""
        final_status = "unknown"
        headers = {
            "Authorization": f"Bearer {settings.VAPI_API_KEY}"
        }
        
        async with httpx.AsyncClient() as client:
            while True:
                try:
                    response = await client.get(f"https://api.vapi.ai/call/{call_id}", headers=headers)
                    if response.status_code == 200:
                        data = response.json()
                        status = data.get("status")
                        # VAPI statuses: queued, ringing, in-progress, forwarding, ended
                        if status == 'ended':
                            logger.info(f"Call {call_id} ended.")
                            final_status = status
                            break
                    else:
                        logger.warning(f"Error checking call status: {response.text}")
                except Exception as e:
                    logger.warning(f"Error checking call status: {e}")
                    await asyncio.sleep(2) 
                    
                await asyncio.sleep(3)
        return final_status
