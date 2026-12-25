"""
08 - Explicit telemetry: reading from the driver, polling and publishing by event.

Start the MQTT broker on localhost:1883, then python examples/08_telemetry.py.
"""

import asyncio
import logging
import random

from _bounded import run_bounded

from kamio import Device, KamioApp, command, telemetry
from kamio.drivers.base import BaseDriver

logger = logging.getLogger("telemetry_demo")


class FakeSensorDriver(BaseDriver):
    async def connect(self):
        pass

    async def disconnect(self):
        pass

    async def execute(self, command_name, params):
        raise NotImplementedError(command_name)

    async def read(self, field_name, params=None):
        if field_name == "temperature":
            return round(random.uniform(20, 26), 1)
        if field_name == "humidity":
            return round(random.uniform(40, 60), 1)
        raise NotImplementedError(field_name)


class EnvironmentSensor(Device):
    temperature: float = telemetry(unit="°C", min=-50, max=80)
    humidity: float = telemetry(unit="%", min=0, max=100)

    async def on_start(self, node):
        await super().on_start(node)
        self.create_task(self.poll, name="sensor-poll", restart=True)

    async def poll(self):
        driver = self.driver
        if driver is None:
            raise RuntimeError("EnvironmentSensor requires a driver")
        while True:
            temperature = await driver.read("temperature")
            humidity = await driver.read("humidity")
            # We send both readings, even if they have not changed.
            await self.publish_telemetry(temperature=temperature, humidity=humidity)
            await asyncio.sleep(1)


class PushSensor(Device):
    co2: float = telemetry(unit="ppm", min=0)

    @command
    async def report(self, ppm: float):
        await self.co2.publish(ppm)
        return {"co2": self.co2.get()}


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883")
    await app.start()
    try:
        sensor = await app.add_device("environment", EnvironmentSensor, driver=FakeSensorDriver())
        push = await app.add_device("co2", PushSensor)
        await push.handle_command("report", {"ppm": 430.0})
        await asyncio.sleep(2)
        logger.info("Latest reading: %s", sensor.get_telemetry_snapshot())
    finally:
        await app.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_bounded(main())
