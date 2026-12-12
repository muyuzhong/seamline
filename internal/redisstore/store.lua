local B, op, sid = KEYS[1], ARGV[1], ARGV[2]
local X, INF = 9, 1e15
local K = B .. 's:' .. sid .. ':'

local function first(key, top)
  -- IDs are consecutive and trimming only removes a prefix.
  return top - redis.call('XLEN', key) + 1
end

if op == 'read' then
  local v = redis.call('HMGET', K .. 'm', 'ep', 'et', 'ct', 'rs')
  if not v[1] then return {'not_found'} end
  local log = ARGV[X] == '1' and 'c' or 'e'
  local top, after, limit = tonumber(log == 'c' and v[3] or v[2]), tonumber(ARGV[X + 1]), tonumber(ARGV[X + 2])
  local out = {}
  if limit > 0 and after < top then
    out = redis.call('XRANGE', K .. log, (after + 1) .. '-0', '+', 'COUNT', limit)
    -- Only the stream ID, body and timestamp cross the wire.
    for _, rec in ipairs(out) do
      rec[2], rec[3] = rec[2][2], rec[2][4]
    end
  end
  return {'ok', v[1], first(K .. log, top), top, tonumber(v[4]), out}
end

local now = tonumber(ARGV[3])
if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- Most bucket ticks have no work. Check the due set before building the run handlers.
local due
if op == 'tick' then
  due = redis.call('ZRANGEBYSCORE', B .. 'wake', '-inf', now, 'LIMIT', 0, 256)
  if #due == 0 then return {'ok', 0} end
end

local HTTL, MAXH, MAXR, MTTL, IWIN = tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8])

local function score(sb, hx, ta)
  local ix = redis.call('ZRANGE', K .. 'ix', 0, 0, 'WITHSCORES')
  redis.call('ZADD', B .. 'wake', math.min(sb, hx, ta + MTTL, ix[2] and tonumber(ix[2]) or INF), sid)
end

local function touch()
  local v = redis.call('HMGET', K .. 'm', 'sb', 'hx')
  if not v[1] then return false end
  redis.call('HSET', K .. 'm', 'ta', now)
  score(tonumber(v[1]), tonumber(v[2]), now)
  return true
end

if op == 'touch' then
  return {touch() and 'ok' or 'not_found'}
end

local TERMINAL = {run_finished = 'completed', run_failed = 'failed', run_interrupted = 'interrupted'}
local NUMS = {'et', 'eb', 'ct', 'cb', 'rb', 'ls', 'le', 'la', 'ca', 'ua', 'ta', 'sb', 'hx'}
local M, S, Q, flags, live

local function fence()
  live = live or string.match(redis.call('INFO', 'replication'), 'master_replid:(%x+)')
  if M.rp == live then return end
  if M.rp then
    -- a new primary may have lost acknowledged writes: a new epoch turns silent seq reuse into an explicit reset
    M.ep = string.sub(redis.sha1hex(M.ep .. live), 1, 12)
    redis.call('SPUBLISH', B .. 'w:' .. sid, 'ecq')
  end
  M.rp = live
  redis.call('HSET', K .. 'm', 'rp', live, 'ep', M.ep)
end

local function load(id)
  sid, K = id, B .. 's:' .. id .. ':'
  local raw = redis.call('HMGET', K .. 'm', 'ep', 'rp', 'st', 'runs', unpack(NUMS))
  if not raw[1] then return false end
  M = {ep = raw[1], rp = raw[2], st = raw[3]}
  for i, f in ipairs(NUMS) do M[f] = tonumber(raw[i + 4]) end
  S, Q, flags = cjson.decode(raw[4]), nil, {}
  fence()
  return true
end

-- Queued entries include full payloads. Active runs rarely need them.
local function queue()
  Q = Q or cjson.decode(redis.call('HGET', K .. 'm', 'queue'))
  return Q
end

local function seqOf(id) return tonumber(string.match(id, '^%d+')) end

local function has(list, v)
  for _, x in ipairs(list) do
    if x == v then return true end
  end
  return false
end

local function find(id)
  for _, r in ipairs(S) do
    if r.id == id then return r end
  end
end

local function holder(iid)
  for _, r in ipairs(S) do
    if has(r.pe, iid) then return r end
  end
end

local function subtree(r)
  if r == S[1] then return S end
  local tree, ids, after = {r}, {[r.id] = true}, false
  for _, c in ipairs(S) do
    if after and ids[c.p] then
      tree[#tree + 1], ids[c.id] = c, true
    end
    after = after or c == r
  end
  return tree, ids
end

local function esize(e) return #e.pl + #e.ty + #e.r + #e.pr + #e.i + 64 end
local function fits(size) return M.rb + M.cb + size <= MAXR end
local function entry(ty, r, pl) return {ty = ty, r = r, pr = '', i = '', pl = pl, k = '', kt = 0, po = ''} end

local function body(e)
  local b = ',"type":' .. cjson.encode(e.ty)
  if e.r ~= '' then b = b .. ',"run_id":' .. cjson.encode(e.r) end
  if e.pr ~= '' then b = b .. ',"parent_run_id":' .. cjson.encode(e.pr) end
  if e.i ~= '' then b = b .. ',"interrupt_id":' .. cjson.encode(e.i) end
  if e.pl ~= '' then b = b .. ',"payload":' .. e.pl end
  return b
end

local function put(log, e)
  local top, bytes, size = log .. 't', log .. 'b', esize(e)
  M[top], M[bytes] = M[top] + 1, M[bytes] + size
  redis.call('XADD', K .. log, M[top] .. '-0', 'b', body(e), 't', now, 'n', size)
  flags[#flags + 1] = log
  return M[top], size
end

local function push(e)
  local seq, size = put('e', e)
  if #S > 0 then M.rb = M.rb + size end
  M.ua, M.ta = now, now
  return seq
end

local function pushEnd(tree, e)
  for j = #tree, 2, -1 do
    push(entry('run_interrupted', tree[j].id, '{"reason":"parent_ended"}'))
  end
  return push(e)
end

local function finish(r, e)
  local tree, ids = subtree(r)
  local seq = pushEnd(tree, e)
  if r == S[1] then
    S = {}
    M.st, M.ls, M.le, M.la, M.rb, M.cb = TERMINAL[e.ty], r.s, seq, now, 0, 0
    redis.call('DEL', K .. 'c')
  else
    local keep = {}
    for _, x in ipairs(S) do
      if not ids[x.id] then keep[#keep + 1] = x end
    end
    S = keep
  end
  return seq
end

local function validateStart(e)
  if e.pr ~= '' then
    if #S == 0 then return 'no_run' end
    if not find(e.pr) then return 'mismatch' end
    if find(e.r) then return 'exists' end
    return nil
  end
  if #S == 0 then return nil end
  if e.po ~= 'interrupt' or e.r == S[1].id then return 'exists' end
  if S[1].id == '' then return 'not_interruptible' end
  if esize(e) > MAXR then return 'quota' end
end

local function validateAppend(e)
  if e.ty == 'run_started' then return validateStart(e) end
  if #S > 0 then
    local r = find(e.r)
    if not r then return 'mismatch' end
    local h = e.ty == 'approval_requested' and holder(e.i)
    if h and h ~= r then return 'mismatch' end
    return nil, r
  end
  if e.r ~= '' or TERMINAL[e.ty] or e.ty == 'approval_requested' then return 'no_run' end
end

local function start(e)
  if e.pr == '' and #S > 0 then
    finish(S[1], entry('run_interrupted', S[1].id, '{"reason":"preempted"}'))
  end
  if not fits(esize(e)) then return 'quota' end
  local r = {id = e.r, p = e.pr, s = 0, pe = {}, l = 0, u = 0, up = now}
  if e.pr == '' then M.st = 'running' end
  S[#S + 1] = r
  r.s, M.sb = push(e), math.min(M.sb, now)
  return nil, r.s
end

local function commit(r, e)
  if not r then return nil, push(e) end
  if not fits(esize(e)) then return 'quota' end
  if e.ty == 'approval_requested' and not has(r.pe, e.i) then r.pe[#r.pe + 1] = e.i end
  if r.u > 0 then r.u = now + r.l end
  r.up = now
  return nil, push(e)
end

local function lookup(log, key)
  if key == '' then return nil end
  local exp = redis.call('ZSCORE', K .. 'ix', log .. key)
  if not exp or now >= tonumber(exp) then return nil end
  M.ta = now
  return tonumber(redis.call('HGET', K .. 'i', log .. key))
end

local function remember(log, key, seq, ttl)
  if key == '' then return end
  redis.call('HSET', K .. 'i', log .. key, seq)
  redis.call('ZADD', K .. 'ix', now + (ttl > 0 and ttl or IWIN), log .. key)
end

local function appendEvent(e)
  local seq = lookup('e', e.k)
  if seq then return nil, seq, 1 end
  local err, r = validateAppend(e)
  if err then return err end
  if TERMINAL[e.ty] then
    seq = finish(r, e)
  elseif e.ty == 'run_started' then
    err, seq = start(e)
  else
    err, seq = commit(r, e)
  end
  if err then return err end
  remember('e', e.k, seq, e.kt)
  return nil, seq, 0
end

local function settle(tid, err, seq, dup)
  redis.call('HSET', K .. 'qr', tid, err or ((dup == 1 and '~' or '=') .. seq))
  redis.call('ZADD', K .. 'ix', now + IWIN, 'q' .. tid)
  flags[#flags + 1] = 'q'
end

local function enqueue(e, tid)
  if find(e.r) then return 'exists' end
  for i, t in ipairs(queue()) do
    if t.e.r == e.r then
      if e.k == '' or e.k ~= t.e.k then return 'exists' end
      settle(t.t, 'exists')
      Q[i] = {t = tid, e = e}
      return nil
    end
  end
  Q[#Q + 1] = {t = tid, e = e}
end

local function target(id)
  if #S == 0 then return nil, 'no_run' end
  if id == '' then return S[1] end
  local r = find(id)
  if r then return r end
  return nil, 'mismatch'
end

local function commandTarget(e)
  if e.ty ~= 'approval_resolved' then return target(e.r) end
  local h = holder(e.i)
  if e.r == '' and h then return h end
  local r, err = target(e.r)
  if not err and r ~= h then return nil, 'not_pending' end
  return r, err
end

local function appendCommand(e)
  local seq = lookup('c', e.k)
  if seq then return nil, seq, 1 end
  local r, err = commandTarget(e)
  if err then return err end
  e.r = r.id
  if e.ty ~= 'cancel' and e.ty ~= 'approval_resolved' and not fits(esize(e)) then return 'quota' end
  seq = put('c', e)
  if e.ty == 'approval_resolved' then
    local pe = {}
    for _, p in ipairs(r.pe) do
      if p ~= e.i then pe[#pe + 1] = p end
    end
    r.pe = pe
  elseif e.ty == 'cancel' then
    local tree = subtree(r)
    for j = 2, #tree do
      e.r = tree[j].id
      put('c', e)
    end
  end
  remember('c', e.k, seq, e.kt)
  M.ta = now
  return nil, seq, 0
end

-- A protected head needs no XRANGE, which would copy its entire payload.
-- Ordinary history needs the record timestamp and the remaining log size.
local function keepUntil(seq, rs, at, n)
  if rs ~= 0 and seq >= rs then return INF end
  if seq >= M.ls and seq <= M.le then
    if now - M.la < HTTL then return M.la + HTTL end
  elseif at and now - at < HTTL and (M.eb - M.rb <= MAXH or n == 1) then
    return at + HTTL
  end
end

local function evict()
  local key, rs = K .. 'e', S[1] and S[1].s or 0
  local n, step, cut = redis.call('XLEN', key), 1, nil
  local exp = keepUntil(M.et - n + 1, rs)
  while n > 0 and not exp do
    if step > 1024 then
      exp = now
      break
    end
    for _, x in ipairs(redis.call('XRANGE', key, cut and (cut .. '-0') or '-', '+', 'COUNT', step)) do
      local seq = seqOf(x[1])
      exp = keepUntil(seq, rs, tonumber(x[2][4]), n)
      if exp then break end
      M.eb, n, cut = M.eb - tonumber(x[2][6]), n - 1, seq + 1
    end
    step = step * 2
  end
  M.hx = exp or INF
  if cut then redis.call('XTRIM', key, 'MINID', cut) end
  local old = redis.call('ZRANGEBYSCORE', K .. 'ix', '-inf', now)
  for _, f in ipairs(old) do
    if string.sub(f, 1, 1) == 'q' then
      redis.call('HDEL', K .. 'qr', string.sub(f, 2))
    else
      redis.call('HDEL', K .. 'i', f)
    end
  end
  if #old > 0 then redis.call('ZREMRANGEBYSCORE', K .. 'ix', '-inf', now) end
end

local function save()
  if #S == 0 then M.sb = INF end
  local args = {'HSET', K .. 'm', 'ep', M.ep, 'st', M.st, 'rs', S[1] and S[1].s or 0, 'runs', cjson.encode(S)}
  if Q then args[#args + 1], args[#args + 2] = 'queue', cjson.encode(Q) end
  for _, f in ipairs(NUMS) do
    local n = #args
    args[n + 1], args[n + 2] = f, M[f]
  end
  redis.call(unpack(args))
  score(M.sb, M.hx, M.ta)
  if #flags > 0 then redis.call('SPUBLISH', B .. 'w:' .. sid, table.concat(flags)) end
end

local function release()
  while #S == 0 and #queue() > 0 do
    local t = table.remove(Q, 1)
    settle(t.t, appendEvent(t.e))
  end
  evict()
  save()
end

local function meta()
  local runs, queued = {}, {}
  for i, r in ipairs(S) do runs[i] = {r.id, r.p, r.s, r.l, r.u, r.pe} end
  for i, t in ipairs(queue()) do queued[i] = t.e.r end
  return {'ok', sid, M.ep, M.st, first(K .. 'e', M.et), M.et, first(K .. 'c', M.ct), M.ct, M.ca, M.ua, runs, queued}
end

local function failure(r)
  local why = r.u > 0 and '{"reason":"worker_lost"}' or '{"reason":"idle_timeout"}'
  return entry('run_failed', r.id, why)
end

local function seal(idle)
  -- Parents precede children. Group by the first expired ancestor so that
  -- interleaved subtrees still finish separately, in start order.
  local groups, failures, keep = {}, {}, {}
  M.sb = INF
  for i, r in ipairs(S) do
    local tree = groups[r.p]
    local deadline = r.u > 0 and r.u or r.up + idle
    if tree then
      tree[#tree + 1] = r
      groups[r.id] = tree
    elseif now >= deadline then
      if i == 1 then
        finish(r, failure(r))
        return
      end
      tree = {r}
      groups[r.id] = tree
      failures[#failures + 1] = tree
    else
      keep[#keep + 1] = r
      M.sb = math.min(M.sb, deadline)
    end
  end
  for _, tree in ipairs(failures) do pushEnd(tree, failure(tree[1])) end
  S = keep
end

local function drop()
  redis.call('DEL', K .. 'm', K .. 'e', K .. 'c', K .. 'i', K .. 'ix', K .. 'qr')
  redis.call('ZREM', B .. 'wake', sid)
  redis.call('SPUBLISH', B .. 'w:' .. sid, 'ecq')
end

local function argEntry()
  return {ty = ARGV[X], r = ARGV[X + 1], pr = ARGV[X + 2], i = ARGV[X + 3], pl = ARGV[X + 4], k = ARGV[X + 5], kt = tonumber(ARGV[X + 6]), po = ARGV[X + 7]}
end

local function reply(err, seq, dup)
  if err then return {err} end
  return {'ok', M.ep, seq, dup}
end

local ops = {}

function ops.ensure()
  if not touch() then
    M, S, Q, flags = {ep = ARGV[X], st = 'idle'}, {}, {}, {}
    for _, f in ipairs(NUMS) do M[f] = 0 end
    M.ca, M.ua, M.ta, M.sb, M.hx = now, now, now, INF, INF
    save()
  end
  load(sid)
  return meta()
end

function ops.meta()
  if not load(sid) then return {'not_found'} end
  return meta()
end

function ops.append()
  if not load(sid) then return {'not_found'} end
  local e = argEntry()
  local err, seq, dup = appendEvent(e)
  local queued = false
  if err == 'exists' and e.po == 'enqueue' then
    err = enqueue(e, ARGV[X + 8])
    queued = not err
  end
  release()
  if queued then return {'queued'} end
  return reply(err, seq, dup)
end

function ops.command()
  if not load(sid) then return {'not_found'} end
  local err, seq, dup = appendCommand(argEntry())
  release()
  return reply(err, seq, dup)
end

function ops.take()
  if not load(sid) then return {'not_found'} end
  local tid = ARGV[X]
  local res = redis.call('HGET', K .. 'qr', tid)
  if res then
    redis.call('HDEL', K .. 'qr', tid)
    redis.call('ZREM', K .. 'ix', 'q' .. tid)
    return {'done', M.ep, res}
  end
  for i, t in ipairs(queue()) do
    if t.t == tid then
      if ARGV[X + 1] ~= '1' then return {'queued'} end
      table.remove(Q, i)
      save()
      return {'withdrawn'}
    end
  end
  return {'not_found'}
end

function ops.lease()
  if not load(sid) then return {'not_found'} end
  if #S == 0 then return {'no_run'} end
  local r = find(ARGV[X])
  if ARGV[X] == '' or not r then return {'mismatch'} end
  r.l, M.ta = tonumber(ARGV[X + 1]), now
  r.u = now + r.l
  M.sb = math.min(M.sb, r.u)
  save()
  return {'ok', r.l, r.u}
end

function ops.tick()
  local idle = tonumber(ARGV[X])
  for _, id in ipairs(due) do
    if not load(id) then
      redis.call('ZREM', B .. 'wake', id)
    elseif now - M.ta > MTTL then
      drop()
    else
      if idle >= 0 then seal(idle) end
      release()
    end
  end
  return {'ok', #due}
end

function ops.list()
  local out = {}
  for _, id in ipairs(redis.call('ZRANGE', B .. 'wake', 0, -1)) do
    if load(id) then out[#out + 1] = meta() end
  end
  return out
end

return ops[op]()
