"""Compare actual SDK processes with an independent unbounded-integer oracle."""
import itertools
import json
import subprocess
import sys

MAX = (1 << 64) - 1

def cases():
    for w in range(3):
        operations = [(k, n) for k in ('reserve', 'ack') for n in range(4)] + [('close', 0)]
        for history in itertools.product(operations, repeat=4):
            yield w, history
    for w in (0, 1, 2**63-1, 2**63, MAX):
        yield w, [('reserve', w), ('ack', w), ('ack', w), ('ack', max(0,w-1)),
                  ('reserve', MAX-w), ('ack', MAX), ('reserve', 1), ('close', 0),
                  ('reserve', 1), ('ack', MAX)]

def oracle():
    lines, expected = [], []
    histories = 0
    for w, history in cases():
        histories += 1
        lines.append(f'new {w}')
        s = a = 0
        closed = False
        for op, n in history:
            lines.append(op if op == 'close' else f'{op} {n}')
            if op == 'reserve':
                ok = not closed and n > 0 and s+n <= MAX and s+n-a <= w
                if ok: s += n
            elif op == 'ack':
                ok = not closed and a <= n <= s
                if ok: a = n
            else:
                closed = True
                ok = True
            assert 0 <= a <= s <= MAX and s-a <= w
            expected.append(f'{int(ok)} {s-a}')
    return '\n'.join(lines)+'\n', expected, histories

def main(commands):
    data, expected, histories = oracle()
    for name, cmd in commands.items():
        p = subprocess.run(cmd, input=data, text=True, capture_output=True, timeout=60, check=True)
        actual = p.stdout.splitlines()
        assert len(actual) == len(expected), (name,len(actual),len(expected))
        for i, (a,b) in enumerate(zip(actual,expected)):
            assert a == b, (name,i,a,b)
        print(f'{name}: {histories} histories, {len(expected)} transitions PASS')

if __name__ == '__main__':
    main(json.loads(sys.argv[1]))
