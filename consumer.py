#!/usr/bin/env python3
from argparse import ArgumentParser, FileType
from configparser import ConfigParser
from confluent_kafka import Consumer

if __name__ == '__main__':
    # Parse the command line.
    parser = ArgumentParser()
    parser.add_argument('config_file', type=FileType('r'))
    args = parser.parse_args()

    # Parse the configuration.
    config_parser = ConfigParser()
    config_parser.read_file(args.config_file)
    config = dict(config_parser['default'])
    config.update(config_parser['consumer'])

    # Create Consumer instance
    consumer = Consumer(config)

    # Subscribe to topic
    topic = "thermostat_readings"
    consumer.subscribe([topic])

    # Poll for new messages from Kafka and print them.
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                print("Waiting...")
            elif msg.error():
                print("ERROR: %s".format(msg.error()))
            else:
                # Extract the (optional) key and value, and print.
                print("Consumed event from topic {topic}: key = {key} value = {value}".format(topic=msg.topic(), key=msg.key(), value=msg.value()))
    except KeyboardInterrupt:
        pass
    finally:
        # Leave group and commit final offsets
        consumer.close()

# This script was deliberately simple, but the steps of configuring consumer, subscribing to a topic, and 
# polling for events are common across all consumers. To get more details on additional configuration changes 
# play around with consumer, check out the getting started guides on Confluent Developer.

# Waiting...
# %6|1766510027.173|GETSUBSCRIPTIONS|rdkafka#consumer-1| [thrd:main]: Telemetry client instance id changed from AAAAAAAAAAAAAAAAAAAAAA to PZ305jmoSPeNHVTZWS838A
# Waiting...
# Consumed event from topic thermostat_readings: key = b'42' value = b'{"sensor_id":42,"location":"kitchen","temperature":22,"read_at":1736521921}'
# Consumed event from topic thermostat_readings: key = b'42' value = b'{"sensor_id":42,"location":"kitchen","temperature":24,"read_at":1736521981}'
# Consumed event from topic thermostat_readings: key = b'151' value = b'{"sensor_id":151,"location":"bedroom","temperature":20,"read_at":1736521923}'
# Consumed event from topic thermostat_readings: key = b'299' value = b'{"sensor_id":299,"location":"living room","temperature":21,"read_at":1736522046}'
# Consumed event from topic thermostat_readings: key = b'42' value = b'{"sensor_id":42,"location":"kitchen","temperature":26,"read_at":1736522101}'
# Consumed event from topic thermostat_readings: key = b'299' value = b'{"sensor_id":299,"location":"living room","temperature":21,"read_at":1736521926}'
# Consumed event from topic thermostat_readings: key = b'151' value = b'{"sensor_id":151,"location":"bedroom","temperature":21,"read_at":1736522043}'

