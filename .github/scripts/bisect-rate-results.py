"""Scratch-only: derive five-trial rates from isolated process receipts/events."""
import json
import pathlib
import sys

def summarize(names_path, root):
    names = [s.split('#', 1)[0].strip() for s in names_path.read_text().splitlines()]
    names = [s for s in names if s]
    if not names or len(names) != len(set(names)):
        raise ValueError('empty or duplicate manifest')
    rows = {n: [] for n in names}
    for trial in range(1, 6):
        folder = root / ('round-%d' % trial)
        statuses, terminals, starts = {}, {}, set()
        for path in folder.glob('[1-4].status'):
            for line in path.read_text().splitlines():
                name, code = line.split()
                statuses.setdefault(name, []).append(int(code))
        for path in folder.glob('[1-4].json'):
            for line in path.read_text(errors='replace').splitlines():
                if not line.strip(): continue
                ev = json.loads(line)
                name, action = ev.get('Test'), ev.get('Action')
                if action == 'run': starts.add(name)
                if action in ('pass', 'fail', 'skip'):
                    terminals.setdefault(name, []).append(action)
        extra = set(statuses) - set(names)
        if extra: raise ValueError('unexpected process receipts: %s' % sorted(extra))
        for name in names:
            codes, ends = statuses.get(name, []), terminals.get(name, [])
            if len(codes) != 1 or len(ends) > 1 or name not in starts or ends == ['skip']:
                verdict = 'NOT_EXERCISED'
            elif codes[0] != 0 or ends == ['fail']:
                verdict = 'FAIL'
            elif ends == ['pass']:
                verdict = 'PASS'
            else:
                verdict = 'NOT_EXERCISED'
            rows[name].append(dict(trial=trial, verdict=verdict, exits=codes, terminal=ends))
    complete = all(all(t['verdict'] != 'NOT_EXERCISED' for t in ts) for ts in rows.values())
    result = dict(complete=complete, trials=5, rows=rows)
    (root / 'rates.json').write_text(json.dumps(result, indent=2) + '\n')
    print('TEST | PASS | FAIL | NOT_EXERCISED | FAILURE RATE')
    for name, ts in rows.items():
        p = sum(t['verdict'] == 'PASS' for t in ts)
        f = sum(t['verdict'] == 'FAIL' for t in ts)
        u = 5-p-f
        rate = '%d/5' % f if not u else 'INCOMPLETE'
        print('%s | %d | %d | %d | %s' % (name, p, f, u, rate))
    return 2 if not complete else int(any(t['verdict'] == 'FAIL' for ts in rows.values() for t in ts))

if __name__ == '__main__':
    try:
        sys.exit(summarize(pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])))
    except (ValueError, OSError, KeyError, IndexError) as exc:
        print('RATE REFUSED: %s' % exc, file=sys.stderr)
        sys.exit(2)
