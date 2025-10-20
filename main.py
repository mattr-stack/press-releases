# main.py for Google Cloud Run
# Press Release Watcher - Cloud Run version

import os
import json
import logging
import tempfile
import re
from pathlib import Path
from email import message_from_bytes
from bs4 import BeautifulSoup
from urllib.parse import urlparse
import base64
import hashlib
import requests
import dateutil.parser
import pytz
import traceback
from flask import Flask, request, jsonify
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
from google.auth import default
from google.oauth2 import service_account
from pyairtable import Api

# Configure logging for Cloud Run
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

app = Flask(__name__)

# Environment variables (to be set in Cloud Run)
GMAIL_LABEL = os.getenv("GMAIL_LABEL", "New Products")
AIRTABLE_API_KEY = os.getenv("AIRTABLE_API_KEY")
BASE_ID = os.getenv("AIRTABLE_BASE_ID")
TABLE_NAME = "All Content"
NAME_FIELD = os.getenv("AIRTABLE_FIELD_NAME", "Name")
FIELD_THREAD = os.getenv("AIRTABLE_FIELD_THREAD", "Gmail Thread ID")
FIELD_SERIES = os.getenv("AIRTABLE_FIELD_SERIES", "Series")
LINK_FIELD = os.getenv("AIRTABLE_FIELD_LINK", "Link to Content Files")
FIELD_EMBARGO = os.getenv("AIRTABLE_FIELD_EMBARGO", "Embargo")
FIELD_WEB_RELEASE = os.getenv("AIRTABLE_FIELD_WEB_RELEASE", "Web Release")
PR_ROOT_FOLDER_ID = os.getenv("PR_ROOT_FOLDER_ID", "14Xt0CL84ukQjiLknVuS95D3XjjQogbFC")

# Cloud storage for tracking processed messages
BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "rr-transcriptions-pr-watcher")  # For storing seen message IDs

# Google Cloud authentication
def get_gmail_credentials():
    """Get Gmail credentials from Secret Manager"""
    try:
        from google.cloud import secretmanager
        from google.oauth2.credentials import Credentials
        
        client = secretmanager.SecretManagerServiceClient()
        project_id = "rr-transcriptions"
        
        # Get token from Secret Manager
        token_name = f"projects/{project_id}/secrets/gmail-token/versions/latest"
        token_response = client.access_secret_version(request={"name": token_name})
        token_data = json.loads(token_response.payload.data.decode("UTF-8"))
        
        scopes = [
            "https://www.googleapis.com/auth/gmail.readonly",
            "https://www.googleapis.com/auth/gmail.modify",
            "https://www.googleapis.com/auth/drive",
            "https://www.googleapis.com/auth/gmail.labels",
            "https://www.googleapis.com/auth/documents"
        ]
        
        credentials = Credentials.from_authorized_user_info(token_data, scopes)
        
        # Refresh if needed
        if not credentials.valid and credentials.expired and credentials.refresh_token:
            from google.auth.transport.requests import Request
            credentials.refresh(Request())
            
        return credentials
        
    except Exception as e:
        log.error("Failed to get Gmail credentials: %s", e)
        raise

def get_default_credentials():
    """Get default Google Cloud credentials for other services"""
    credentials, project = default(scopes=[
        "https://www.googleapis.com/auth/cloud-platform"
    ])
    return credentials

# Cloud Storage functions for tracking seen messages
def load_seen_ids_from_gcs():
    """Load seen message IDs from Google Cloud Storage"""
    try:
        from google.cloud import storage
        client = storage.Client()
        bucket = client.bucket(BUCKET_NAME)
        blob = bucket.blob("seen_message_ids.json")
        
        if blob.exists():
            data = json.loads(blob.download_as_text())
            log.info("Loaded %d seen message IDs from GCS", len(data))
            return set(data)
        else:
            log.info("No existing seen IDs file in GCS")
            return set()
    except Exception as e:
        log.warning("Failed to load seen IDs from GCS: %s", e)
        return set()

def save_seen_ids_to_gcs(seen_ids):
    """Save seen message IDs to Google Cloud Storage"""
    try:
        from google.cloud import storage
        client = storage.Client()
        bucket = client.bucket(BUCKET_NAME)
        blob = bucket.blob("seen_message_ids.json")
        
        blob.upload_from_string(
            json.dumps(list(seen_ids)),
            content_type='application/json'
        )
        log.info("Saved %d seen message IDs to GCS", len(seen_ids))
    except Exception as e:
        log.error("Failed to save seen IDs to GCS: %s", e)

# [Include all your existing helper functions here - I'll show the key ones]

def should_exclude_image(filename, file_size=None):
    """Check if an image should be excluded based on name patterns and size"""
    EXCLUDED_IMAGES = {
        "f187c185-e2e4-4812-8d5f-28917517d19b",
        "signature", "logo-small", "email-footer", "unsubscribe",
        "pixel.gif", "tracking.png", "spacer.gif"
    }
    MIN_IMAGE_SIZE = 1024
    MAX_IMAGE_SIZE = 50 * 1024 * 1024
    
    if not filename:
        return True
    
    filename_lower = filename.lower()
    for pattern in EXCLUDED_IMAGES:
        if pattern.lower() in filename_lower:
            return True
    
    if file_size is not None:
        if file_size < MIN_IMAGE_SIZE or file_size > MAX_IMAGE_SIZE:
            return True
    
    return False

def get_label_id(svc, name):
    """Get Gmail label ID by name"""
    try:
        labs = svc.users().labels().list(userId="me").execute().get("labels", [])
        for label in labs:
            if label["name"] == name:
                return label["id"]
        raise ValueError(f"Label '{name}' not found")
    except Exception as e:
        log.error("Failed to get label ID for '%s': %s", name, e)
        raise

def fetch_new_messages(svc, label_id, seen):
    """Fetch new unread messages with the specified label"""
    try:
        resp = svc.users().messages().list(
            userId="me",
            labelIds=[label_id, "UNREAD"],
            maxResults=20
        ).execute()
        msgs = resp.get("messages", [])
        new = [m for m in msgs if m["id"] not in seen]
        log.info("Found %d total messages, %d new", len(msgs), len(new))
        return new
    except Exception as e:
        log.error("Failed to fetch messages: %s", e)
        return []

# [Include your other helper functions: extract_body_and_attachments, 
#  create_drive_folder, upload_to_drive, create_summary_doc, etc.]

def process_messages():
    """Main processing function - adapted from your check_once()"""
    try:
        # -- NEW LOGGING: Mark the start and check environment variables --
        log.info("--- Starting new processing run ---")
        log.info(f"Using Gmail Label: '{GMAIL_LABEL}'")
        log.info(f"Target Airtable Base ID: '{BASE_ID}'")
        log.info(f"Target Airtable Table Name: '{TABLE_NAME}'")
        log.info(f"Airtable API Key is {'SET' if AIRTABLE_API_KEY else 'NOT SET'}")
        
        # Get credentials
        gmail_creds = get_gmail_credentials()
        default_creds = get_default_credentials()
        # -- NEW LOGGING: Confirm credentials loaded --
        log.info("Successfully authenticated with Google services.")
        
        gmail_svc = build("gmail", "v1", credentials=gmail_creds)
        drive_svc = build("drive", "v3", credentials=default_creds)
        docs_svc = build("docs", "v1", credentials=default_creds)
        
        # Get label and load seen messages
        label_id = get_label_id(gmail_svc, GMAIL_LABEL)
        # -- NEW LOGGING: Confirm label ID was found --
        log.info(f"Found Label ID for '{GMAIL_LABEL}': {label_id}")
        
        seen = load_seen_ids_from_gcs()
        
        # Airtable setup
        api = Api(AIRTABLE_API_KEY)
        table = api.base(BASE_ID).table(TABLE_NAME)
        
        # Get or create series
        series_id = get_series_id(api)
        
        # Fetch new messages
        # -- NEW LOGGING: Announce message fetching attempt --
        log.info(f"Fetching new messages with label ID '{label_id}' and UNREAD status...")
        msgs = fetch_new_messages(gmail_svc, label_id, seen)
        
        # -- CRITICAL LOGGING: This is the most important new line --
        log.info(f"Found {len(msgs)} new messages to process.")
        
        if not msgs:
            log.info("No new messages found. Ending processing run.")
            return {"status": "success", "processed": 0}
        
        processed_count = 0
        
        for i, m in enumerate(msgs, 1):
            mid, tid = m["id"], m["threadId"]
            try:
                log.info(f"--- Processing message {i}/{len(msgs)} (ID: {mid}) ---")
                
                # Mark as seen to avoid reprocessing
                seen.add(mid)
                
                # [Your existing message processing logic here]
                # You can add more logs within your logic, for example:
                # log.info(f"Message {mid}: Found X attachments.")
                # log.info(f"Message {mid}: Creating Drive folder...")
                # log.info(f"Message {mid}: Uploading to Airtable...")
                
                processed_count += 1
                log.info(f"Successfully processed message {mid}.")
                
            except Exception as e:
                # -- ENHANCED ERROR LOGGING --
                log.error(f"Failed to process message {mid}: {e}\n{traceback.format_exc()}")
                continue
        
        # Save updated seen IDs
        save_seen_ids_to_gcs(seen)
        
        log.info("--- Completed processing run. Processed %d messages ---", processed_count)
        return {"status": "success", "processed": processed_count}
        
    except Exception as e:
        # -- ENHANCED ERROR LOGGING --
        log.error(f"A critical error occurred in process_messages: {e}\n{traceback.format_exc()}")
        return {"status": "error", "message": str(e)}

def get_series_id(api, series_name="Press Release"):
    """Get or create a series record in Airtable"""
    try:
        tbl = api.base(BASE_ID).table("Series")
        rec = tbl.first(formula=f"{{Name}} = '{series_name}'")
        if rec:
            return rec["id"]
        
        r = tbl.create({"Name": series_name})
        log.info("Created new series: %s", r["id"])
        return r["id"]
    except Exception as e:
        log.error("Failed to get/create series '%s': %s", series_name, e)
        raise

# Flask routes
@app.route("/", methods=["GET"])
def health_check():
    """Health check endpoint"""
    return jsonify({"status": "healthy", "service": "press-release-watcher"})

@app.route("/process", methods=["POST"])
def trigger_processing():
    """Main endpoint to trigger message processing"""
    try:
        # Verify request (optional - add auth token verification)
        auth_token = request.headers.get("Authorization")
        expected_token = os.getenv("TRIGGER_TOKEN")
        
        if expected_token and auth_token != f"Bearer {expected_token}":
            return jsonify({"error": "Unauthorized"}), 401
        
        result = process_messages()
        return jsonify(result)
        
    except Exception as e:
        log.error("Error in trigger_processing: %s", e)
        return jsonify({"error": str(e)}), 500

@app.route("/webhook", methods=["POST"])
def gmail_webhook():
    """Webhook endpoint for Gmail push notifications (optional)"""
    try:
        # Handle Gmail push notification
        # This would be used if you set up Pub/Sub notifications
        data = request.get_json()
        log.info("Received webhook: %s", data)
        
        # Trigger processing
        result = process_messages()
        return jsonify(result)
        
    except Exception as e:
        log.error("Error in webhook: %s", e)
        return jsonify({"error": str(e)}), 500

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)