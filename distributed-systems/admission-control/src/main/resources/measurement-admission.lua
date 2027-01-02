-- MS-001 전용: 검증 TC의 고정 슬롯 및 sleep 구현과 분리한다.
local slots, leases, queue, scores, states, running, results, instances, sequence, peaks, heartbeat1, heartbeat2, events = unpack(KEYS)
local action, request, owner, token, score, limit, result = unpack(ARGV)
local function available(preferred)
    for offset = 0, 1 do
        local id = tostring((tonumber(preferred) - 1 + offset) % 2 + 1)
        local heartbeat = id == '1' and heartbeat1 or heartbeat2
        if redis.call('HGET', instances, id) == 'ACTIVE' and redis.call('EXISTS', heartbeat) == 1
           and tonumber(redis.call('HGET', slots, id) or '0') < tonumber(limit) then return id end
    end
end
local function grant(id, instance, notify)
    local lease = tostring(redis.call('INCR', sequence))
    redis.call('HINCRBY', slots, instance, 1)
    redis.call('HSET', leases, id, instance .. '|' .. lease)
    redis.call('HSET', states, id, 'LEASED')
    -- 최초 발급은 HTTP 201로, 대기열 재할당은 선연결된 WebSocket 알림으로 전달한다.
    if notify then redis.call('PUBLISH', events, 'LEASE|' .. id .. '|' .. instance .. '|' .. lease) end
    return instance .. '|' .. lease
end
if action == 'ADMIT' then
    if redis.call('HEXISTS', states, request) == 1 then
        return redis.call('HGET', leases, request) or redis.call('HGET', states, request)
    end
    redis.call('HSET', scores, request, score)
    local instance = available(owner)
    if instance and redis.call('ZCARD', queue) == 0 then return grant(request, instance, false) end
    redis.call('ZADD', queue, score, request)
    redis.call('HSET', states, request, 'QUEUED')
    return 'QUEUED'
end
if redis.call('HGET', leases, request) ~= owner .. '|' .. token then return 'INVALID_LEASE' end
if action == 'START' then
    if redis.call('HGET', scores, request) ~= score then return 'INVALID_TIME' end
    if redis.call('HGET', states, request) ~= 'LEASED' then return 'ALREADY_STARTED' end
    redis.call('HSET', states, request, 'RUNNING')
    local n = redis.call('HINCRBY', running, owner, 1)
    if n > tonumber(redis.call('HGET', peaks, owner) or '0') then redis.call('HSET', peaks, owner, n) end
    return 'STARTED'
elseif action == 'FINISH' then
    if redis.call('HGET', states, request) ~= 'RUNNING' then return 'NOT_RUNNING' end
    redis.call('HSET', states, request, 'FINISHED')
    redis.call('HSET', results, request, result)
    redis.call('HINCRBY', running, owner, -1)
    redis.call('HINCRBY', slots, owner, -1)
    redis.call('HDEL', leases, request)
    while redis.call('ZCARD', queue) > 0 do
        local instance = available(owner)
        if not instance then break end
        local nextRequest = redis.call('ZRANGE', queue, 0, 0)[1]
        redis.call('ZREM', queue, nextRequest)
        grant(nextRequest, instance, true)
    end
    return 'FINISHED'
end
return redis.error_reply('Unknown measurement action')
