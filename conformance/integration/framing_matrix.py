"""Actual process-to-process framing parity, not actor protocol parity."""
import struct
import subprocess
import sys
import json

MAX = 1 << 20

def run(cmd, data):
    return subprocess.run(cmd, input=data, capture_output=True, timeout=15)

def main(commands):
    payloads = [b'{}', b'\x00', b'\xff', 'é😀'.encode(), bytes(range(256)),
                b'x'*255, b'x'*256, b'x'*65535, b'x'*65536, b'x'*(MAX-1), b'x'*MAX]
    invalid = [b'', b'\x00', b'\x00\x00', b'\x00\x00\x00',
               struct.pack('>I',0), struct.pack('>I',MAX+1),
               struct.pack('>I',0x80000000), struct.pack('>I',0xffffffff),
               struct.pack('>I',1), struct.pack('>I',2)+b'x']
    pairs = rejected = 0
    for payload in payloads:
        canonical = struct.pack('>I',len(payload))+payload
        for src, cmd in commands.items():
            encoded = run(cmd,canonical)
            assert encoded.returncode==0 and encoded.stdout==canonical, (src,len(payload),encoded.returncode)
            for dst, peer in commands.items():
                echoed = run(peer,encoded.stdout)
                assert echoed.returncode==0 and echoed.stdout==canonical,(src,dst,len(payload),echoed.returncode)
                pairs+=1
    for name,cmd in commands.items():
        for data in invalid:
            result=run(cmd,data)
            assert result.returncode!=0 and not result.stdout,(name,data,result.returncode)
            rejected+=1
    print(f'PASS: {len(commands)} SDKs, {pairs} ordered-pair roundtrips, {rejected} malformed-frame rejections')

if __name__=='__main__':
    main(json.loads(sys.argv[1]))
