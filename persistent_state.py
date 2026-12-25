"""Atomic state; corrupt state blocks new worker, never overwrites trading history."""
import json,os,tempfile
from pathlib import Path

def load_state(path):
    p=Path(path)
    if not p.exists():
        return {"auto":False,"trades":[],"acct":{},"positions":{},"execution_pending":{},"cooldowns":{},"eva_verified_schema":1}
    st=json.loads(p.read_text())
    if not isinstance(st,dict):
        raise RuntimeError("Invalid EVA state")
    for k,v in (("trades",[]),("acct",{}),("positions",{}),("execution_pending",{}),("cooldowns",{})):
        if k in st and not isinstance(st[k],type(v)):
            raise RuntimeError("Invalid EVA state field")
        st.setdefault(k,v)
    if not st.get("eva_verified_schema"):
        # Preserve old journal and conservative legacy loss guard; never promote guesses to verified PnL.
        for trade in st["trades"]:trade.setdefault("verified",False)
        for a in st["acct"].values():
            a["legacy_guard_pnl"]=a.get("pnl",0)
            a["pnl"]=0.0
        st["eva_verified_schema"]=1
    st["auto"]=False
    return st

def save_state(path,st):
    p=Path(path);p.parent.mkdir(parents=True,exist_ok=True)
    temp=None
    try:
        with tempfile.NamedTemporaryFile("w",dir=p.parent,prefix=".eva-state-",delete=False) as f:
            temp=Path(f.name)
            json.dump(st,f,ensure_ascii=False,allow_nan=False)
            f.flush();os.fsync(f.fileno())
        os.replace(temp,p)
        fd=os.open(p.parent,os.O_RDONLY)
        try:os.fsync(fd)
        finally:os.close(fd)
    finally:
        if temp is not None and temp.exists():
            temp.unlink()

def verify_volume():
    if not os.getenv("RAILWAY_SERVICE_ID"):
        return
    p=Path("/data")
    mounted=os.path.ismount(p)
    if not mounted:
        try:
            mounted=any(len(x.split())>4 and x.split()[4]=="/data" for x in Path("/proc/self/mountinfo").read_text().splitlines())
        except OSError:
            pass
    if (os.getenv("RAILWAY_VOLUME_MOUNT_PATH")!="/data"
            or os.getenv("RAILWAY_VOLUME_NAME")!="bybit_eva_bot-volume"
            or not p.is_dir() or p.is_symlink() or not os.access(p,os.R_OK|os.W_OK|os.X_OK) or not mounted):
        raise RuntimeError("EVA requires confirmed persistent /data")
