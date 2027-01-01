-- TC-003 전용 상태 머신: 상태 점검, 권한 변경, 복구를 Redis에서 원자적으로 처리한다.
local slots, leases, queue, scores, states, running, audit, channel,
      instances, heartbeat1, heartbeat2, control, metrics = unpack(KEYS)
local action, request, owner, token, score = unpack(ARGV)
local function heartbeat(id) return id == '1' and heartbeat1 or heartbeat2 end
local function status(id) return redis.call('HGET', instances, id) or 'ABSENT' end
local function record(kind, id, instance, lease)
    local time = redis.call('TIME')
    redis.call('RPUSH', audit, table.concat({kind, id, instance or '-', lease or '-',
        redis.call('HGET', scores, id) or '0',
        redis.call('HGET', slots, '1') or '0', redis.call('HGET', slots, '2') or '0',
        redis.call('HGET', running, '1') or '0', redis.call('HGET', running, '2') or '0',
        redis.call('ZCARD', queue), redis.call('HLEN', leases), status('1'), status('2'),
        redis.call('HGET', control, 'pid-1') or '-', redis.call('HGET', control, 'pid-2') or '-',
        time[1] * 1000 + math.floor(time[2] / 1000)}, '|'))
end
local function available(preferred)
    for offset = 0, 1 do
        local id = tostring((tonumber(preferred) - 1 + offset) % 2 + 1)
        if status(id) == 'ACTIVE' and tonumber(redis.call('HGET', slots, id) or '0') < 5 then
            return id
        end
    end
end
local function grant(id, instance, lease)
    redis.call('HINCRBY', slots, instance, 1)
    redis.call('HSET', leases, id, instance .. '|' .. lease)
    redis.call('HSET', states, id, 'LEASED')
    record('GRANT', id, instance, lease)
    redis.call('PUBLISH', channel, 'LEASE|' .. id .. '|' .. instance .. '|' .. lease)
end
local function drain()
    while redis.call('ZCARD', queue) > 0 do
        local instance = available('1')
        if not instance then break end
        local id = redis.call('ZRANGE', queue, 0, 0)[1]
        redis.call('ZREM', queue, id)
        grant(id, instance, token .. ':' .. redis.call('HINCRBY', control, 'sequence', 1))
    end
end

if action == 'BOOT' then
    -- 재시작 직후 권한을 먼저 보존한 채 할당을 차단한다.
    redis.call('HSET', instances, owner, 'CLEAR')
    redis.call('HSET', control, 'pid-' .. owner, token, 'miss-' .. owner, '0')
    redis.call('HDEL', control, 'frozen-' .. owner)
    redis.call('DEL', heartbeat(owner))
    record('CLEAR', '-', owner, token)
    return 'CLEAR'
elseif action == 'HEARTBEAT' then
    if status(owner) == 'ACTIVE' and not redis.call('HGET', control, 'frozen-' .. owner) then
        redis.call('SET', heartbeat(owner), token, 'PX', 3000)
        return 'ALIVE'
    end
    return 'SKIPPED'
elseif action == 'MONITOR' then
    if status(owner) ~= 'ACTIVE' then return status(owner) end
    if redis.call('EXISTS', heartbeat(owner)) == 1 then
        local previous = tonumber(redis.call('HGET', control, 'miss-' .. owner) or '0')
        redis.call('HSET', control, 'miss-' .. owner, '0')
        if previous > 0 then record('RESET', '-', owner, '0') end
        return 'ALIVE'
    end
    local misses = redis.call('HINCRBY', control, 'miss-' .. owner, 1)
    record('MISS', '-', owner, tostring(misses))
    if misses >= 3 then
        -- TTL 누락만으로는 기존 권한과 슬롯을 회수하지 않는다.
        redis.call('HSET', instances, owner, 'INACTIVE')
        record('INACTIVE', '-', owner, tostring(misses))
    end
    return tostring(misses)
elseif action == 'FREEZE' then
    redis.call('HSET', control, 'frozen-' .. owner, '1')
    record('FROZEN', '-', owner, token)
    return 'FROZEN'
elseif action == 'RECOVER' then
    if status(owner) ~= 'CLEAR' then return 'NOT_CLEAR' end
    local old = redis.call('HGETALL', leases)
    for i = 1, #old, 2 do
        local id, lease = old[i], old[i + 1]
        if string.sub(lease, 1, 2) == owner .. '|' then
            local previous = redis.call('HGET', states, id)
            if previous == 'RUNNING' then redis.call('HINCRBY', running, owner, -1) end
            redis.call('HSET', states, id, 'FAILED')
            local oldToken = string.sub(lease, 3)
            record('FAIL', id, owner, oldToken)
            redis.call('HDEL', leases, id)
            redis.call('HINCRBY', slots, owner, -1)
            record('REVOKE', id, owner, oldToken)
            redis.call('PUBLISH', channel, 'FAILED|' .. id)
        end
    end
    if tonumber(redis.call('HGET', slots, owner) or '0') ~= 0 or
       tonumber(redis.call('HGET', running, owner) or '0') ~= 0 then
        return redis.error_reply('Recovery left occupied slots')
    end
    record('RECOVERED', '-', owner, token)
    redis.call('HSET', instances, owner, 'ACTIVE')
    redis.call('SET', heartbeat(owner), token, 'PX', 3000)
    record('ACTIVE', '-', owner, token)
    drain()
    return 'ACTIVE'
elseif action == 'ADMIT' then
    if redis.call('HEXISTS', states, request) == 1 then
        return redis.call('HGET', leases, request) or redis.call('HGET', states, request)
    end
    redis.call('HSET', scores, request, score)
    record('REQUEST', request, owner, '-')
    local instance = available(owner)
    if instance and redis.call('ZCARD', queue) == 0 then
        grant(request, instance, token)
        return instance .. '|' .. token
    end
    redis.call('ZADD', queue, score, request)
    redis.call('HSET', states, request, 'QUEUED')
    record('QUEUE', request)
    return 'QUEUED'
end

if redis.call('HGET', leases, request) ~= owner .. '|' .. token then return 'INVALID_LEASE' end
if action == 'START' then
    if status(owner) ~= 'ACTIVE' then return 'UNAVAILABLE' end
    if redis.call('HGET', states, request) ~= 'LEASED' then return 'ALREADY_STARTED' end
    redis.call('HSET', states, request, 'RUNNING')
    redis.call('HINCRBY', running, owner, 1)
    record('START', request, owner, token)
    return 'STARTED'
elseif action == 'FINISH' then
    if redis.call('HGET', states, request) ~= 'RUNNING' then return 'NOT_RUNNING' end
    redis.call('HINCRBY', running, owner, -1)
    redis.call('HSET', states, request, 'FINISHED')
    record('FINISH', request, owner, token)
    redis.call('HDEL', leases, request)
    redis.call('HINCRBY', slots, owner, -1)
    record('RELEASE', request, owner, token)
    drain()
    redis.call('PUBLISH', channel, 'DONE|' .. request)
    return 'FINISHED'
end
return redis.error_reply('Unknown lifecycle action')
