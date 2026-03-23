import asyncio
import logging
import json
import urllib.request
from typing import Optional

logger = logging.getLogger("resilientx.alerting")

class BaseAlert:
    """Base class for alerting hooks."""
    def on_failure(self, service: str, exception: Exception, **kwargs):
        pass

    def on_retry(self, service: str, attempt: int, delay: float, exception: Exception, **kwargs):
        pass

    def on_success(self, service: str, **kwargs):
        pass

    def set_circuit_state(self, service: str, state: str):
        pass

    async def _send_async(self, url: str, payload: dict, headers: dict = None):
        if headers is None:
            headers = {"Content-Type": "application/json"}
        
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        
        # Run synchronous urlopen in a thread pool to avoid blocking the event loop
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(None, urllib.request.urlopen, req)
        except Exception as e:
            logger.error(f"Failed to send alert to {url}: {e}")

class SlackAlert(BaseAlert):
    def __init__(self, webhook_url: str):
        self.webhook_url = webhook_url

    def _send_message(self, text: str):
        asyncio.create_task(self._send_async(self.webhook_url, {"text": text}))

    def on_failure(self, service: str, exception: Exception, **kwargs):
        self._send_message(f"🚨 *Service Failure*: `{service}` failed with `{type(exception).__name__}: {str(exception)}`")

    def on_retry(self, service: str, attempt: int, delay: float, exception: Exception, **kwargs):
        pass # Optional: could alert on retries but usually too noisy

    def set_circuit_state(self, service: str, state: str):
        icon = "🛑" if state == "open" else "⚠️" if state == "half_open" else "✅"
        self._send_message(f"{icon} *Circuit State Changed*: `{service}` is now `{state}`")

class TelegramAlert(BaseAlert):
    def __init__(self, bot_token: str, chat_id: str):
        self.bot_token = bot_token
        self.chat_id = chat_id
        self.api_url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"

    def _send_message(self, text: str):
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": "Markdown"
        }
        asyncio.create_task(self._send_async(self.api_url, payload))

    def on_failure(self, service: str, exception: Exception, **kwargs):
        self._send_message(f"🚨 *Service Failure*\nService: `{service}`\nError: `{type(exception).__name__}: {str(exception)}`")

    def set_circuit_state(self, service: str, state: str):
        icon = "🛑" if state == "open" else "⚠️" if state == "half_open" else "✅"
        self._send_message(f"{icon} *Circuit State Changed*\nService: `{service}`\nState: `{state}`")

class EmailAlert(BaseAlert):
    # Depending on configuration, it may use SMTP or a webhook (like SendGrid).
    # For simplicity, we implement a webhook-based email alert (e.g. SendGrid)
    def __init__(self, webhook_url: str, to_email: str, api_key: str):
        self.webhook_url = webhook_url
        self.to_email = to_email
        self.api_key = api_key

    def _send_message(self, subject: str, text: str):
        # Example payload structure for a generic email API
        payload = {
            "to": self.to_email,
            "subject": subject,
            "text": text
        }
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.api_key}"
        }
        asyncio.create_task(self._send_async(self.webhook_url, payload, headers))

    def on_failure(self, service: str, exception: Exception, **kwargs):
        self._send_message(f"Service Failure: {service}", f"Service {service} failed with exception: {exception}")

    def set_circuit_state(self, service: str, state: str):
        self._send_message(f"Circuit State Changed: {service}", f"Service {service} transitioned to state: {state}")
