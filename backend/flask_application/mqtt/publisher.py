import json
import time
import random
import ssl

import paho.mqtt.client as mqtt

import os
from dotenv import load_dotenv

load_dotenv()


BROKER = os.getenv("MQTT_BROKER")
PORT = int(os.getenv("MQTT_PORT", "8883"))

MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

TOPIC = "factory/machine/M001/sensors"


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2
)

client.username_pw_set(
    MQTT_USERNAME,
    MQTT_PASSWORD
)

client.tls_set(
    tls_version=ssl.PROTOCOL_TLS
)

client.connect(
    BROKER,
    PORT,
    60
)


while True:

    data = {
        "Type": random.choice(["L", "M"]),

        "Air temperature [K]": round(
            random.uniform(295, 305), 2
        ),

        "Process temperature [K]": round(
            random.uniform(305, 315), 2
        ),

        "Rotational speed [rpm]": random.randint(
            1400, 1800
        ),

        "Torque [Nm]": round(
            random.uniform(30, 60), 2
        ),

        "Tool wear [min]": random.randint(
            50, 200
        )
    }

    message = json.dumps(data)

    result = client.publish(
    TOPIC,
    message
    )

    print("Publish result:", result.rc)

    print("\nPublished sensor data:")
    print(message)

    time.sleep(5)