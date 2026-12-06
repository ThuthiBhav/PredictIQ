import json
import os
import ssl
import sys

import paho.mqtt.client as mqtt
from dotenv import load_dotenv


load_dotenv()

MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

print("MQTT username:", repr(MQTT_USERNAME))
print("Password loaded:", bool(MQTT_PASSWORD))


sys.path.append(
    os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))
    )
)

from utils import predict_machine


BROKER = os.getenv(
    "MQTT_BROKER",
    "dd2f9c99.ala.asia-southeast1.emqxsl.com"
)

PORT = int(
    os.getenv(
        "MQTT_PORT",
        "8883"
    )
)

CA_CERT = os.path.join(
    os.path.dirname(__file__),
    "certs",
    "emqx-ca.crt"
)

SENSOR_TOPIC = "factory/machine/+/sensors"
RESULT_TOPIC = "factory/machine/result"


def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties=None
):

    if reason_code == 0:

        print("Connected to EMQX MQTT broker")

        client.subscribe(SENSOR_TOPIC)

        print(f"Subscribed to: {SENSOR_TOPIC}")

    else:

        print(
            f"MQTT connection failed. Reason code: {reason_code}"
        )


def on_message(client, userdata, msg):

    try:

        print("\n-----------------------------")
        print("MQTT message received")
        print("-----------------------------")

        payload = msg.payload.decode()

        print("Raw message:")
        print(payload)

        data = json.loads(payload)

        print("\nSensor data:")
        print(data)

        # Run ML prediction
        result = predict_machine(data)

        print("\nML Prediction:")
        print(result)

        # Combine sensor data + prediction
        mqtt_result = {
            "sensor_data": data,
            "machine_failure": result["machine_failure"],
            "failure_probability": result["failure_probability"],
            "failure_type": result["failure_type"],
            "alert": result["alert"]
        }

        print("\nFinal MQTT result:")
        print(mqtt_result)

        # Publish prediction result
        client.publish(
            RESULT_TOPIC,
            json.dumps(mqtt_result)
        )

        print("\nPrediction + sensor data published")

    except Exception as e:

        print("\nError processing MQTT message:")
        print(e)


def start_mqtt():

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2
    )

    # MQTT username/password
    client.username_pw_set(
        MQTT_USERNAME,
        MQTT_PASSWORD
    )

    # TLS/SSL
    client.tls_set(
        ca_certs=CA_CERT,
        tls_version=ssl.PROTOCOL_TLS
    )

    client.on_connect = on_connect
    client.on_message = on_message

    print("Connecting to EMQX MQTT broker...")

    client.connect(
        BROKER,
        PORT,
        60
    )

    client.loop_forever()


if __name__ == "__main__":
    start_mqtt()