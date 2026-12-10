#!/usr/bin/env python3
"""Manual real-companion PTY regression; pass built pi and pi-rs-durable paths."""
import http.server
import json
import os
import pty
import select
import shutil
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
from pathlib import Path

if len(sys.argv) != 3:
    raise SystemExit('usage: real_fork_pty.py PI_BINARY DURABLE_BINARY')

class Provider(http.server.BaseHTTPRequestHandler):
    count = 0
    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        Provider.count += 1
        answer = f'ANSWER_{Provider.count}'
        output = {'type':'message','role':'assistant','content':[{'type':'output_text','text':answer}]}
        event = {'type':'response.completed','response':{'status':'completed','output':[output],'usage':{'input_tokens':1,'output_tokens':1}}}
        delta = {'type':'response.output_text.delta','output_index':0,'delta':answer}
        body = f'data: {json.dumps(delta)}\n\ndata: {json.dumps(event)}\n\n'.encode()
        self.send_response(200)
        self.send_header('Content-Type','text/event-stream')
        self.send_header('Content-Length',str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *_): pass

server = http.server.ThreadingHTTPServer(('127.0.0.1',0), Provider)
threading.Thread(target=server.serve_forever, daemon=True).start()
endpoint = f'http://127.0.0.1:{server.server_port}/v1/responses'
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    home = root/'home'
    home.mkdir()
    (home/'settings.json').write_text(json.dumps({'tuiMode':'regular','quietStartup':True,'theme':'dark','terminal':{'images':False}}))
    front = root/'pi'
    companion = root/'pi-rs-durable'
    shutil.copy2(sys.argv[1], front)
    shutil.copy2(sys.argv[2], companion)
    db = root/'history.sqlite'
    env = dict(os.environ, PI_RS_HOME=str(home), OPENAI_API_KEY='fixture-key', TERM='xterm-256color')
    seed = subprocess.Popen([str(companion),'--db',str(db),'--endpoint',endpoint,'--model','fixture','--rpc'], stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=env)
    def send(request):
        seed.stdin.write(json.dumps(request)+'\n'); seed.stdin.flush()
    pending = b''
    def until(predicate):
        global pending
        deadline=time.monotonic()+20
        while time.monotonic()<deadline:
            while b'\n' in pending:
                line,pending=pending.split(b'\n',1)
                value=json.loads(line)
                if predicate(value): return value
            if select.select([seed.stdout],[],[],1)[0]:
                chunk=os.read(seed.stdout.fileno(),65536)
                if not chunk: raise AssertionError('seed companion exited')
                pending+=chunk
        raise AssertionError('seed timed out')
    send({'type':'get_state','id':'state'})
    session=until(lambda f:f.get('id')=='state')['data']['sessionId']
    for text in ['COMMON_ANCESTOR','SECOND_PROMPT']:
        send({'type':'prompt','message':text})
        assert until(lambda f:f.get('type')=='agent_end')['success']
    seed.stdin.close()
    assert seed.wait(timeout=10)==0
    master,slave=pty.openpty()
    import fcntl
    fcntl.ioctl(slave,termios.TIOCSWINSZ,struct.pack('HHHH',32,110,0,0))
    proc=subprocess.Popen([str(front),'--durable','--tui','--db',str(db),'--endpoint',endpoint,'--conversation',session],stdin=slave,stdout=slave,stderr=slave,env=env,cwd=root)
    os.close(slave)
    output=b''
    def wait_text(needle, timeout=15):
        global output
        until=time.monotonic()+timeout
        start=len(output)
        while time.monotonic()<until:
            ready,_,_=select.select([master],[],[],.1)
            if ready:
                output+=os.read(master,65536)
                if needle.encode() in output[start:]: return
        raise AssertionError(f'missing {needle!r}: {output[-12000:]!r}')
    try:
        wait_text('ANSWER_2')
        baseline=len(output)
        os.write(master,b'/tree\r')
        wait_text('Session tree')
        tree_end=len(output)
        os.write(master,b'\x1b[A\r')
        wait_text('Forked to new session')
        text=output[baseline:].decode(errors='replace')
        after=output[tree_end:].decode(errors='replace')
        boundary=after.rfind('Durable session ID')
        assert boundary >= 0, repr(after)
        fork=after[boundary:]
        assert '\x1b[3J' not in text, repr(text)
        for value in ['COMMON_ANCESTOR','ANSWER_1','SECOND_PROMPT']:
            assert fork.count(value)==1, (value,repr(fork))
        assert fork.find('COMMON_ANCESTOR') < fork.find('ANSWER_1') < fork.find('SECOND_PROMPT'), repr(fork)
        assert 'ANSWER_2' not in fork, repr(fork)
        print('real fork PTY passed')
    finally:
        proc.kill(); proc.wait(timeout=5); os.close(master)
server.shutdown()
