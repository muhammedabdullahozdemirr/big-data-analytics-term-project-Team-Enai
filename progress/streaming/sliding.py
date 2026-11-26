W, H = 30, 86400


def step(buf, ev):
    aid, ts = ev[0], ev[1]
    buf = [b for b in buf if b[1] >= ts - H]
    partners = [b for b in buf if b[0] != aid]
    buf.append(ev)
    return buf[-W:], partners
