from kafka import KafkaProducer
from faker import Faker
import json
import random
import time
import threading
import sys
from datetime import datetime, timezone


fake = Faker()
producer = None
shutdown_event = threading.Event()

def event_network_traffic(src_ip=None, dst_ip=None, dst_port=None, bytes_sent=None):
    if not dst_ip:
        rand = random.randint(0, 10)
        if rand < 8:
            dst_ip = fake.ipv4_private()
        else:
            dst_ip = fake.ipv4_public()
    return {
        "action": "network-traffic",
        "source": {
            "ip": src_ip or fake.ipv4_private(),
            "port": fake.port_number(is_dynamic=True),
            "bytes": bytes_sent or random.randint(50, 1024),
        },
        "destination": {
            "ip": dst_ip,
            "port": dst_port or fake.port_number(is_system=True),
            "bytes": random.randint(50, 1024),
        },
    }

def event_login_success(ip=None, user=None):
    return {
        "action": "login-success",
        "user": {"name": user or fake.user_name()},
        "source": {"ip": ip or fake.ipv4_private()},
    }

def event_login_failure(ip=None, user=None):
    return {
        "action": "login-failure",
        "user": {"name": user or fake.user_name()},
        "source": {"ip": ip or fake.ipv4_private()},
    }

def alert_password_spray():
    ip = fake.ipv4_private()
    events = []
    count = random.randint(5, 10)
    for _ in range(count):
        events.append(event_login_failure(ip=ip))
    return events

def alert_exfiltration():
    MB = 1024 * 1024
    GB = MB * 1024

    events = []
    src_ip = fake.ipv4_private()
    dst_ip = fake.ipv4_public()
    dst_port = random.choice([20, 21, 22, 445])

    total_bytes = random.randint(GB, GB * 10)
    event_count = random.randint(5, 15)
    avg_bytes = int(total_bytes / event_count)

    for _ in range(event_count):
        bytes_sent = avg_bytes + random.randint(MB * 10, MB * 100)
        events.append(event_network_traffic(src_ip, dst_ip, dst_port, bytes_sent))
    return events

def alert_brute_force_success():
    ip = fake.ipv4_private()
    user = fake.user_name()
    events = []
    count = random.randint(10, 15)
    for _ in range(count):
        events.append(event_login_failure(ip=ip, user=user))
    events.append(event_login_success(ip=ip, user=user))
    return events

def alert_honeypot_login():
    event = random.choice([event_login_success, event_login_failure])
    return [event(user="superadmin")]

def background_noise():
    while not shutdown_event.is_set():
        rand = random.randint(0, 10)
        if rand < 3:
            event = event_login_success()
        elif rand < 5:
            event = event_login_failure()
        else:
            event = event_network_traffic()

        event["timestamp"] = datetime.now(timezone.utc).isoformat()
        producer.send('security-events', value=event)
        time.sleep(random.randint(1, 20) / 100)

def inject_alerts():
    while not shutdown_event.is_set():
        time.sleep(random.randint(15, 30))
        alert_type = random.choice([
            "password spray",
            "exfiltration",
            "brute force success",
            "honeypot login",
        ])
        if alert_type == "password spray":
            events = alert_password_spray()
        elif alert_type == "exfiltration":
            events = alert_exfiltration()
        elif alert_type == "brute force success":
            events = alert_brute_force_success()
        elif alert_type == "honeypot login":
            events = alert_honeypot_login()

        print(f"Generating {alert_type} event(s)")
        for event in events:
            event["timestamp"] = datetime.now(timezone.utc).isoformat()
            print(f"Event: {event}")
            producer.send('security-events', value=event)
            time.sleep(random.randint(1, 20) / 10)

def main():
    global producer
    for x in range(20):
        print(f"Redpanda connection attempt: {x+1}/20")
        try:
            producer = KafkaProducer(
                bootstrap_servers='redpanda:9092',
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            if producer:
                break
        except Exception:
            time.sleep(x * 1)

    if not producer:
        print("Could not connect to Redpanda\nExiting")
        sys.exit(1)

    try:
        print("Starting mock event generation")
        alert_thread = threading.Thread(target=inject_alerts, daemon=True)
        alert_thread.start()
        background_noise()

    except KeyboardInterrupt:
        pass

    finally:
        producer.flush(timeout=5)
        producer.close()

if __name__ == "__main__":
    main()
