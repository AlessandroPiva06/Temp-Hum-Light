import asyncio
import json
import logging

import tornado.web
import tornado.websocket
import aiomqtt

BROKER = "test.mosquitto.org"
TOPIC_TEMPERATURE = "sensor/temperature"
TOPIC_HUMIDITY = "sensor/humidity"
TOPIC_LIGHT = "sensor/light"

clients = set()

class MainHandler(tornado.web.RequestHandler):
    def get(self):
        self.render("index.html")


class WSHandler(tornado.websocket.WebSocketHandler):
    def check_origin(self, origin):
        return True

    def open(self):
        print("WebSocket aperto")
        clients.add(self)

    def on_close(self):
        print("WebSocket chiuso")
        clients.remove(self)


async def mqtt_listener():

    logging.info("Connessione al broker MQTT...")

    async with aiomqtt.Client(BROKER) as client:
        await client.subscribe(TOPIC_TEMPERATURE)
        logging.info(f"Iscritto al TOPIC_TEMPERATURE: {TOPIC_TEMPERATURE}")

        async for message in client.messages:
            payload = message.payload.decode()
            data_temp = json.loads(payload)

            ws_message = json.dumps({
                "type": "sensor",
                "data_temp": data_temp
            })

            # inoltro ai client WebSocket
            for c in list(clients):
                await c.write_message(ws_message)

        await client.subscribe(TOPIC_LIGHT)
        logging.info(f"Iscritto al TOPIC_LIGHT: {TOPIC_TEMPERATURE}")

        async for message in client.messages:
            payload = message.payload.decode()
            data_light = json.loads(payload)

            ws_message = json.dumps({
                "type": "sensor",
                "data_light": data_light
            })

            # inoltro ai client WebSocket
            for c in list(clients):
                await c.write_message(ws_message)

        await client.subscribe(TOPIC_HUMIDITY)
        logging.info(f"Iscritto al TOPIC_HUMIDITY: {TOPIC_HUMIDITY}")

        async for message in client.messages:
            payload = message.payload.decode()
            data_hum = json.loads(payload)

            ws_message = json.dumps({
                "type": "sensor",
                "data_hum": data_hum
            })

            # inoltro ai client WebSocket
            for c in list(clients):
                await c.write_message(ws_message)


async def main():
    logging.basicConfig(level=logging.INFO)

    app = tornado.web.Application(
        [
            (r"/", MainHandler),
            (r"/ws", WSHandler),
        ],
        template_path="templates",
    )

    app.listen(8888)
    print("Server Tornado avviato su http://localhost:8888")

    asyncio.create_task(mqtt_listener())

    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
