import json
from pathlib import Path


def load_persisted(state):
    state.MESSAGES.clear()
    state.MESSAGE_COUNTERS.clear()
    state.PINS.clear()
    state.TOPICS.clear()
    if not state.DATA_DIR.exists():
        return
    for f in state.DATA_DIR.glob('*.json'):
        name = f.stem
        try:
            if name.endswith('.pins'):
                continue
            if name.endswith('.topic'):
                continue
            with open(f, 'r', encoding='utf-8') as fh:
                msgs = json.load(fh)
                state.MESSAGES[name] = msgs
                maxid = 0
                for m in msgs:
                    try:
                        mid = int(m.get('id', 0))
                        if mid > maxid:
                            maxid = mid
                    except Exception:
                        continue
                state.MESSAGE_COUNTERS[name] = maxid + 1
        except Exception:
            continue
    for f in state.DATA_DIR.glob('*.pins.json'):
        room = f.stem.replace('.pins', '')
        try:
            with open(f, 'r', encoding='utf-8') as fh:
                pins = json.load(fh)
                state.PINS[room] = pins
        except Exception:
            state.PINS[room] = []
    for f in state.DATA_DIR.glob('*.topic.json'):
        room = f.stem.replace('.topic', '')
        try:
            with open(f, 'r', encoding='utf-8') as fh:
                t = json.load(fh)
                state.TOPICS[room] = t
        except Exception:
            state.TOPICS[room] = ''


def save_room(state, room: str):
    try:
        state.DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = state.DATA_DIR / (room + '.json.tmp')
        final = state.DATA_DIR / (room + '.json')
        with open(tmp, 'w', encoding='utf-8') as fh:
            json.dump(state.MESSAGES.get(room, []), fh, ensure_ascii=False)
        tmp.replace(final)
    except Exception as e:
        print('Failed to save room', room, e)


def save_pins(state, room: str):
    try:
        state.DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = state.DATA_DIR / (room + '.pins.json.tmp')
        final = state.DATA_DIR / (room + '.pins.json')
        with open(tmp, 'w', encoding='utf-8') as fh:
            json.dump(state.PINS.get(room, []), fh, ensure_ascii=False)
        tmp.replace(final)
    except Exception as e:
        print('Failed to save pins for', room, e)


def save_topic(state, room: str):
    try:
        state.DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = state.DATA_DIR / (room + '.topic.json.tmp')
        final = state.DATA_DIR / (room + '.topic.json')
        with open(tmp, 'w', encoding='utf-8') as fh:
            json.dump(state.TOPICS.get(room, ''), fh, ensure_ascii=False)
        tmp.replace(final)
    except Exception as e:
        print('Failed to save topic for', room, e)


def export_room(state, room: str) -> str:
    try:
        outdir = state.DATA_DIR / 'exports'
        outdir.mkdir(parents=True, exist_ok=True)
        ts = __import__('datetime').datetime.now().strftime('%Y%m%d-%H%M%S')
        fname = f"{room}-{ts}.txt"
        fpath = outdir / fname
        with open(fpath, 'w', encoding='utf-8') as fh:
            for m in state.MESSAGES.get(room, []):
                if m.get('type') == 'msg':
                    edited = ' (edited)' if m.get('edited') else ''
                    reactions = ''
                    if 'reactions' in m:
                        reactions = ' ' + json.dumps({k: len(v) for k, v in m['reactions'].items()}, ensure_ascii=False)
                    fh.write(f"[{m.get('id')}] {m.get('from')}: {m.get('text')}{edited}{reactions}\n")
        return str(fpath)
    except Exception as e:
        print('export failed', e)
        return ''

