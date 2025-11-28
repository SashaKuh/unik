import random

class RoomBot:
    def __init__(self, name='RoomBot'):
        self.name = name

    def handle_command(self, sender, text):
        text = text.strip()
        parts = text.split(maxsplit=2)
        cmd = parts[1].lower() if len(parts) > 1 else ''
        arg = parts[2] if len(parts) > 2 else ''
        if cmd == 'roll':
            return f"{sender} просить кинути кубик: випало {random.randint(1,6)}"
        if cmd == 'echo':
            return f"Echo: {arg}"
        return "Я RoomBot. Команди: @bot roll, @bot echo <text>"

