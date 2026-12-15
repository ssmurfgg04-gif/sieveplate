#!/usr/bin/env python3
"""Power-loss ordering audit from an strace -y log.
Model (ext4/xfs, data=ordered): a file's DATA is durable only after fsync(file);
a create/rename/unlink is durable only after fsync(parent dir) *after* it.
Every claimed-durable op (ACK n) must be preceded by the right sequence."""
import re, sys, os
lines = open(sys.argv[1]).read().splitlines()
segs, cur = {}, []
for l in lines:
    m = re.search(r'write\(2<[^>]*>, "ACK (\d)', l)
    if m: segs[int(m.group(1))] = cur; cur = []
    else: cur.append(l)
def calls(seg, name):
    out = []
    for i, l in enumerate(seg):
        m = re.match(r'(?:\d+\s+)?%s\((.*)\)\s+= (-?\d+)' % name, l)
        if m: out.append((i, m.group(1)))
    return out
def fsyncs(seg):
    r = []
    for i, l in enumerate(seg):
        m = re.search(r'fd?(?:data)?sync\((\d+)<([^>]*)>\)', l)
        if m: r.append((i, m.group(2)))
    return r
def renames(seg):
    r = []
    for i, args in calls(seg, 'rename') + calls(seg, 'renameat2'):
        p = re.findall(r'"([^"]+)"', args)
        if len(p) >= 2: r.append((i, p[0], p[-1]))
    return r
ok_all = True
def verdict(name, ok, why):
    global ok_all; ok_all &= ok
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: {why}")
# op1: put()
s = segs[1]; fs = fsyncs(s); rn = renames(s)
r = [x for x in rn if '/objects/' in x[2]]
if r:
    i, src, dst = r[0]; d = os.path.dirname(dst)
    verdict("put(): file fsync before rename", any(j < i and '/tmp/' in p for j, p in fs), "data durable before it becomes visible")
    verdict("put(): parent-dir fsync after rename", any(j > i and p == d for j, p in fs), "rename itself durable before ACK")
# op2: put_deferred x3 + flush
s = segs[2]; fs = fsyncs(s); rn = [x for x in renames(s) if '/objects/' in x[2]]
verdict("flush(): every deferred object fsynced", all(any(p == dst for _, p in fs) for _, _, dst in rn) and len(rn) == 3, f"{len(rn)} renames")
verdict("flush(): every shard dir fsynced", all(any(p == os.path.dirname(dst) for _, p in fs) for _, _, dst in rn), "dir entries durable")
# op3: new EventLog file
s = segs[3]; fs = fsyncs(s)
verdict("EventLog create: file data fsync", any(p.endswith('fresh.jsonl') for _, p in fs), "flush() => fdatasync")
verdict("EventLog create: parent-dir fsync", any(p.endswith('/ev') for _, p in fs), "new file's dir entry durable")
# op4: put() of an object that is only deferred
s = segs[4]; fs = fsyncs(s)
verdict("put() after put_deferred(same bytes): fsyncs it", any('/objects/' in p and not os.path.isdir(p) for _, p in fs), "durable-on-return really means durable")
print("OVERALL:", "PASS" if ok_all else "FAIL"); sys.exit(0 if ok_all else 1)
