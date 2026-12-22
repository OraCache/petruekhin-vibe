"""Generate an isolated benchmark overlay. Never patch product sources on disk."""
import json
from pathlib import Path

base = Path(__file__).resolve().parent
pkg = base.parents[1] / 'internal/sharding'
for keys in (1024, 10_000_000):
    out = base.parent / 'work' / ('_' + str(keys))
    out.mkdir(parents=True, exist_ok=True)
    files = {str(pkg / 'seed_test.go'): str(base / 'seed_test.go.in')}
    for name in ('controller', 'machine'):
        src = pkg / (name + '.go')
        dst = out / src.name
        text = src.read_text()
        if name == 'controller':
            marker = 'if cfg.Persistence != nil {'
            hook = 'fixtureRoutes(cfg, top)'
        else:
            marker = 'return m\n}'
            hook = 'fixtureFill(m)'
            text = text.replace('sharding/v5 ', f'ycbench/{keys}/sharding/v5 ')
        if text.count(marker) != 1:
            raise ValueError(f'bootstrap hook changed: {src}')
        dst.write_text(text.replace(marker, hook + '\n\t' + marker))
        files[str(src)] = str(dst)
    seed = out / 'seed.go'
    seed.write_text((base / 'seed.go.in').read_text() + f'\nconst fixtureKeys = {keys}\n')
    files[str(pkg / 'seed.go')] = str(seed)
    (out / 'overlay.json').write_text(json.dumps({'Replace': files}))
