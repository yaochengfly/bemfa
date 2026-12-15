"""Support for bemfa service."""
from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

import paho.mqtt.client as mqtt

from homeassistant.const import EVENT_STATE_CHANGED
from homeassistant.core import HomeAssistant

from .const import (
    INTERVAL_PING_RECEIVE,
    INTERVAL_PING_SEND,
    MAX_PING_LOST,
    MQTT_HOST,
    MQTT_KEEPALIVE,
    MQTT_PORT,
    MQTT_RECONNECT_MAX_DELAY,
    MQTT_RECONNECT_MIN_DELAY,
    TOPIC_PING,
    TOPIC_PUBLISH,
)
from .sync import Sync

_LOGGING = logging.getLogger(__name__)


class BemfaMqtt:
    """Set up mqtt connections to bemfa service, subscribe topics and publish messages."""

    def __init__(
        self, hass: HomeAssistant, uid: str, entity_ids: list[str] | None
    ) -> None:
        """Initialize."""
        self._hass = hass
        self._uid = uid
        self._client_lock = threading.Lock()
        self._mqttc: mqtt.Client | None = None

        self._topic_to_sync: dict[str, Sync] = {}

        self._remove_listener: Any = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._pong_event = asyncio.Event()
        self._ping_lost: int = 0
        self._connected: bool = False
        self._stopped: bool = False

    def _build_mqtt_client(self) -> mqtt.Client:
        """Create and configure a new paho-mqtt client instance."""
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
            client_id=self._uid,
            clean_session=True,
            protocol=mqtt.MQTTv311,
        )
        client.reconnect_delay_set(
            min_delay=MQTT_RECONNECT_MIN_DELAY,
            max_delay=MQTT_RECONNECT_MAX_DELAY,
        )
        client.on_connect = self._mqtt_on_connect
        client.on_disconnect = self._mqtt_on_disconnect
        client.on_message = self._mqtt_on_message
        return client

    @staticmethod
    def _teardown_client(client: mqtt.Client | None) -> None:
        """Safely stop and disconnect an MQTT client."""
        if client is None:
            return
        client.on_connect = None
        client.on_disconnect = None
        client.on_message = None
        try:
            client.disconnect()
        except Exception:  # noqa: BLE001
            _LOGGING.debug("Error disconnecting Bemfa MQTT client", exc_info=True)
        try:
            client.loop_stop()
        except Exception:  # noqa: BLE001
            _LOGGING.debug("Error stopping Bemfa MQTT loop", exc_info=True)

    def _start_new_client(self) -> None:
        """Tear down any existing client and start a fresh non-blocking MQTT client."""
        with self._client_lock:
            old_client = self._mqttc
            self._mqttc = None
            self._connected = False

        self._teardown_client(old_client)

        if self._stopped:
            return

        new_client = self._build_mqtt_client()
        new_client.connect_async(MQTT_HOST, MQTT_PORT, MQTT_KEEPALIVE)

        with self._client_lock:
            if self._stopped:
                self._teardown_client(new_client)
                return
            self._mqttc = new_client
            new_client.loop_start()

    def create_sync(self, sync: Sync) -> None:
        """Add a topic to our watching list."""
        self._topic_to_sync[sync.topic] = sync
        client = self._mqttc
        if client is not None and self._connected:
            try:
                client.subscribe(sync.topic, 1)
                client.publish(
                    TOPIC_PUBLISH.format(topic=sync.topic),
                    sync.generate_msg(),
                )
            except Exception:  # noqa: BLE001
                _LOGGING.exception(
                    "Failed to subscribe/publish topic %s (%s)",
                    sync.topic,
                    sync.entity_id,
                )

    def modify_sync(self, sync: Sync) -> None:
        """Modify a sync."""
        if sync.topic in self._topic_to_sync:
            self._topic_to_sync[sync.topic] = sync
            client = self._mqttc
            if client is not None and self._connected:
                try:
                    client.publish(
                        TOPIC_PUBLISH.format(topic=sync.topic),
                        sync.generate_msg(),
                    )
                except Exception:  # noqa: BLE001
                    _LOGGING.exception(
                        "Failed to publish modified topic %s (%s)",
                        sync.topic,
                        sync.entity_id,
                    )

    def destroy_sync(self, topic: str) -> None:
        """Remove a topic from our watching list."""
        self._topic_to_sync.pop(topic, None)
        client = self._mqttc
        if client is not None and self._connected:
            try:
                client.unsubscribe(topic)
            except Exception:  # noqa: BLE001
                _LOGGING.exception("Failed to unsubscribe topic %s", topic)

    def connect(self) -> None:
        """Connect to Bemfa service without blocking the HA event loop."""
        self._stopped = False
        self._ping_lost = 0

        if self._remove_listener is None:
            self._remove_listener = self._hass.bus.async_listen(
                EVENT_STATE_CHANGED, self._state_listener
            )

        _LOGGING.info(
            "Starting Bemfa MQTT client (%s:%s, keepalive=%ss)",
            MQTT_HOST,
            MQTT_PORT,
            MQTT_KEEPALIVE,
        )
        self._start_new_client()

        if self._watchdog_task is None or self._watchdog_task.done():
            self._watchdog_task = self._hass.loop.create_task(self._watchdog_loop())

    async def _async_reset_client(self, reason: str) -> None:
        """Rebuild the MQTT client in an executor thread."""
        if self._stopped:
            return
        _LOGGING.warning("Forcing Bemfa MQTT client reset: %s", reason)
        try:
            await self._hass.async_add_executor_job(self._start_new_client)
        except Exception:  # noqa: BLE001
            _LOGGING.exception("Failed to reset Bemfa MQTT client")

    async def _watchdog_loop(self) -> None:
        """Periodically verify MQTT liveness via Bemfa ping topic."""
        try:
            while not self._stopped:
                await asyncio.sleep(INTERVAL_PING_SEND)
                if self._stopped:
                    break

                client = self._mqttc
                if not self._connected or client is None:
                    self._ping_lost += 1
                    _LOGGING.warning(
                        "Bemfa MQTT not connected (%d/%d)",
                        self._ping_lost,
                        MAX_PING_LOST,
                    )
                    if self._ping_lost >= MAX_PING_LOST:
                        self._ping_lost = 0
                        await self._async_reset_client("disconnected timeout")
                    continue

                self._pong_event.clear()
                _LOGGING.debug("Sending heartbeat to topic %s", TOPIC_PING)
                try:
                    info = client.publish(TOPIC_PING, "ping")
                    if info.rc != mqtt.MQTT_ERR_SUCCESS:
                        _LOGGING.warning(
                            "Failed to publish Bemfa ping (rc=%s)", info.rc
                        )
                except Exception:  # noqa: BLE001
                    _LOGGING.exception("Exception while publishing Bemfa ping")

                try:
                    await asyncio.wait_for(
                        self._pong_event.wait(), timeout=INTERVAL_PING_RECEIVE
                    )
                    self._ping_lost = 0
                    _LOGGING.debug("Heartbeat received, ping lost count reset")
                except asyncio.TimeoutError:
                    if self._stopped:
                        break
                    # If the client was replaced while waiting, start fresh on next cycle
                    if client is not self._mqttc:
                        continue
                    self._ping_lost += 1
                    _LOGGING.warning(
                        "Heartbeat (topic=%s) not received within %ss, ping lost count: %d/%d",
                        TOPIC_PING,
                        INTERVAL_PING_RECEIVE,
                        self._ping_lost,
                        MAX_PING_LOST,
                    )
                    if self._ping_lost >= MAX_PING_LOST:
                        self._ping_lost = 0
                        await self._async_reset_client("consecutive ping timeouts")
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            _LOGGING.exception("Unexpected error in Bemfa MQTT watchdog loop")

    def _stop_async_resources(self) -> mqtt.Client | None:
        """Cancel watchdog, remove listeners, and detach current MQTT client."""
        self._stopped = True
        self._connected = False

        if self._watchdog_task is not None:
            self._watchdog_task.cancel()
            self._watchdog_task = None

        remove_listener = self._remove_listener
        self._remove_listener = None
        if remove_listener is not None:
            try:
                remove_listener()
            except Exception:  # noqa: BLE001
                _LOGGING.debug("Error removing state listener", exc_info=True)

        with self._client_lock:
            client = self._mqttc
            self._mqttc = None
        return client

    def disconnect(self) -> None:
        """Disconnect from Bemfa service synchronously."""
        _LOGGING.info("Disconnecting Bemfa MQTT client")
        client = self._stop_async_resources()
        self._teardown_client(client)

    async def async_disconnect(self) -> None:
        """Disconnect from Bemfa service without blocking the HA event loop."""
        _LOGGING.info("Disconnecting Bemfa MQTT client")
        client = self._stop_async_resources()
        if client is not None:
            await self._hass.async_add_executor_job(self._teardown_client, client)

    def _on_mqtt_connected(self, client: mqtt.Client) -> None:
        """Re-subscribe and publish states on HA event loop after CONNACK."""
        if self._stopped or client is not self._mqttc:
            return

        self._connected = True
        self._ping_lost = 0

        try:
            client.subscribe(TOPIC_PING, 1)
        except Exception:  # noqa: BLE001
            _LOGGING.exception("Failed to subscribe to Bemfa ping topic")

        syncs = list(self._topic_to_sync.values())
        _LOGGING.info(
            "Connected to Bemfa MQTT (%s:%s), syncing %d topics",
            MQTT_HOST,
            MQTT_PORT,
            len(syncs),
        )
        for sync in syncs:
            try:
                client.subscribe(sync.topic, 1)
                client.publish(
                    TOPIC_PUBLISH.format(topic=sync.topic),
                    sync.generate_msg(),
                )
            except Exception:  # noqa: BLE001
                _LOGGING.exception(
                    "Failed to sync topic %s (%s) after connect",
                    sync.topic,
                    sync.entity_id,
                )

    def _on_mqtt_disconnected(self, client: mqtt.Client, rc: int) -> None:
        """Handle MQTT disconnection on HA event loop."""
        if client is not self._mqttc:
            return
        self._connected = False
        if not self._stopped:
            _LOGGING.warning(
                "Disconnected from Bemfa MQTT (rc=%s), waiting for reconnect", rc
            )

    def _mqtt_on_connect(
        self, client: mqtt.Client, _userdata: Any, _flags: Any, rc: int
    ) -> None:
        """Paho on_connect callback (runs in paho background thread)."""
        try:
            if client is not self._mqttc or self._stopped:
                return
            if rc == 0:
                self._hass.loop.call_soon_threadsafe(self._on_mqtt_connected, client)
            else:
                _LOGGING.warning("Bemfa MQTT connect failed with rc=%s", rc)
        except Exception:  # noqa: BLE001
            _LOGGING.exception("Error in Bemfa MQTT on_connect callback")

    def _mqtt_on_disconnect(
        self, client: mqtt.Client, _userdata: Any, rc: int
    ) -> None:
        """Paho on_disconnect callback (runs in paho background thread)."""
        try:
            if client is not self._mqttc:
                return
            self._connected = False
            self._hass.loop.call_soon_threadsafe(
                self._on_mqtt_disconnected, client, rc
            )
        except Exception:  # noqa: BLE001
            _LOGGING.exception("Error in Bemfa MQTT on_disconnect callback")

    def _state_listener(self, event) -> None:
        new_state = event.data.get("new_state")
        if new_state is None or not self._connected:
            return
        client = self._mqttc
        if client is None:
            return
        entity_id = new_state.entity_id
        for topic, sync in list(self._topic_to_sync.items()):
            if entity_id in sync.get_watched_entity_ids():
                try:
                    client.publish(
                        TOPIC_PUBLISH.format(topic=topic),
                        sync.generate_msg(),
                    )
                except Exception:  # noqa: BLE001
                    _LOGGING.exception(
                        "Failed to publish state change for %s (%s)",
                        entity_id,
                        topic,
                    )

    def _mqtt_on_message(self, client: mqtt.Client, _userdata: Any, message) -> None:
        """Paho on_message callback (runs in paho background thread)."""
        try:
            if client is not self._mqttc or self._stopped:
                return

            payload = message.payload.decode("utf-8", errors="replace")
            _LOGGING.debug(
                "Received message on topic %s: %s", message.topic, payload
            )

            if message.topic == TOPIC_PING:
                self._hass.loop.call_soon_threadsafe(self._pong_event.set)
                return

            sync = self._topic_to_sync.get(message.topic)
            if sync is not None:
                sync.resolve_msg(payload)
            else:
                _LOGGING.warning(
                    "Received message on unknown topic %s, ignored",
                    message.topic,
                )
        except Exception:  # noqa: BLE001
            _LOGGING.exception(
                "Error handling Bemfa MQTT message on topic %s",
                getattr(message, "topic", "<unknown>"),
            )
