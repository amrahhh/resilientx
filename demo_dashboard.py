import asyncio
import random
import threading
import time
from resilientx import resilient
from resilientx.server import start_dashboard

# Multiple functions sharing the same 'payment_gateway' service state
@resilient(service="payment_gateway", retries=3, circuit_breaker=True, failure_threshold=3, recovery_timeout=10.0)
async def process_stripe_payment():
    if random.random() < 0.7:
        raise ConnectionError("Stripe API Timeout")
    return "Stripe Success"

@resilient(service="payment_gateway") # Inherits state/config from 'payment_gateway'
async def process_paypal_payment():
    if random.random() < 0.7:
        raise ConnectionError("PayPal API Timeout")
    return "PayPal Success"

@resilient(service="notification_service", retries=5, circuit_breaker=True, failure_threshold=5)
async def send_slack_alert():
    if random.random() < 0.3:
        raise ValueError("Slack Rate Limit")
    return "Slack Sent"

async def run_simulations():
    print("📈 Starting Heavy Load Simulation...")
    while True:
        # Run payments (they share the same circuit breaker!)
        tasks = [
            process_stripe_payment(),
            process_paypal_payment(),
            send_slack_alert()
        ]
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.sleep(0.5)

def main():
    loop = asyncio.new_event_loop()
    sim_thread = threading.Thread(target=lambda: loop.run_until_complete(run_simulations()), daemon=True)
    sim_thread.start()

    print("🚀 ResilientX Enterprise Control Plane: http://127.0.0.1:8000")
    print("💡 Try the 'KILL SWITCH' or observe the 'LIVE EVENT STREAM'!")
    
    start_dashboard(port=8000)

if __name__ == "__main__":
    main()
