#!/usr/bin/env python3
"""Real localhost TCP process test; no performance claim."""
import concurrent.futures
import pathlib
import socket
import subprocess
import tempfile
import time

ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=ROOT/"target"/"debug"
def ports():
    sockets=[socket.socket() for _ in range(6)]
    try:
        for s in sockets: s.bind(("127.0.0.1",0))
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets: s.close()

def main():
    p=ports()
    with tempfile.TemporaryDirectory() as td:
        path=pathlib.Path(td)
        config=path/"cluster.conf"
        config.write_text("12345\n42\n"+"".join(f"127.0.0.1:{p[i*2]} 127.0.0.1:{p[i*2+1]}\n" for i in range(3)))
        logs=[(path/f"r{i}.log").open("w+") for i in range(3)]
        processes=[subprocess.Popen([BIN/"rabia-server",config,str(i)],stdout=logs[i],stderr=logs[i]) for i in range(3)]
        def call(i,client,seq,*args):
            result=subprocess.run([BIN/"rabia-cli",f"127.0.0.1:{p[2*i+1]}",str(client),str(seq),*map(str,args)],text=True,capture_output=True,timeout=40)
            assert result.returncode==0,result.stderr
            return result.stdout.strip()
        try:
            for i in range(3):
                deadline=time.monotonic()+10
                while True:
                    assert processes[i].poll() is None
                    try:
                        with socket.create_connection(("127.0.0.1",p[2*i+1]),timeout=.2):pass
                        break
                    except OSError:
                        if time.monotonic()>deadline:raise
                        time.sleep(.05)
            assert call(0,1,1,"put",7,100)=="none"
            assert call(1,1,2,"get",7)=="100"
            processes[0].kill();processes[0].wait(timeout=5)
            assert call(2,1,3,"delete",7)=="100"
            assert call(1,1,1,"put",7,100)=="none" # cached, not reapplied
            assert call(2,1,4,"get",7)=="none"
            assert call(1,1,1,"put",7,999)=="conflict"
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                jobs=[ex.submit(call,1+i%2,10+i,1,"put",100+i,i+5) for i in range(4)]
                assert [j.result() for j in jobs]==["none"]*4
            for i in range(4):assert call(2,10+i,2,"get",100+i)==str(i+5)
            print("PASS: TCP cross-replica KV, one crash, retry, ID conflict, concurrent clients")
        finally:
            for proc in processes:
                if proc.poll() is None:proc.terminate()
            for proc in processes:
                try:proc.wait(timeout=3)
                except subprocess.TimeoutExpired:proc.kill();proc.wait()
            for i,log in enumerate(logs):
                log.seek(0);print(f"replica {i} log: {log.read()}");log.close()
if __name__=="__main__":main()
