-- KEYS use one unique test namespace (and one Redis Cluster hash tag).
-- All state transitions and their audit entries are serialized by Redis.
local slots, leases, queue, scores, states, running, audit, channel = unpack(KEYS)
local action, request, owner, token, score = unpack(ARGV)

-- 이력관리
local function record(kind, id, instance, lease)
    redis.call('RPUSH', audit, table.concat({kind, id, instance or '-', lease or '-',
        redis.call('HGET', scores, id) or '0',
        redis.call('HGET', slots, '1') or '0', redis.call('HGET', slots, '2') or '0',
        redis.call('HGET', running, '1') or '0', redis.call('HGET', running, '2') or '0',
        redis.call('ZCARD', queue), redis.call('HLEN', leases)}, '|'))
end

-- 5이하가 아닌 5보다 작을때 발급 할 수 있어야 하며, 자신의 인스턴스 뿐 아니라 등록된 모든 인스턴스를 탐색해야된다. 
local function available()
    for i = 1, 2 do
        if tonumber(redis.call('HGET', slots, tostring(i)) or '0') < 5 then
            return tostring(i)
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

if action == 'ADMIT' then
    if redis.call('HEXISTS', states, request) == 1 then
        return redis.call('HGET', leases, request) or 'QUEUED'
    end
    redis.call('HSET', scores, request, score)
    local instance
    -- TC-002는 요청을 받은 인스턴스의 조회와 할당을 같은 Lua 실행에서 처리한다.
    if owner == '-' then
        instance = available()
    else
        if tonumber(redis.call('HGET', slots, owner) or '0') < 5 then instance = owner end
    end
    if instance and (owner ~= '-' or redis.call('ZCARD', queue) == 0) then
        grant(request, instance, token)
        return instance .. '|' .. token
    end
    redis.call('ZADD', queue, score, request)
    redis.call('HSET', states, request, 'QUEUED')
    record('QUEUE', request)
    return 'QUEUED'
end

if redis.call('HGET', leases, request) ~= owner .. '|' .. token then
    return 'INVALID_LEASE'
end

if action == 'START' then
    if redis.call('HGET', states, request) ~= 'LEASED' then return 'ALREADY_STARTED' end
    redis.call('HSET', states, request, 'RUNNING')
    redis.call('HINCRBY', running, owner, 1)
    record('START', request, owner, token)
    return 'STARTED'
end

if action == 'FINISH' then
    if redis.call('HGET', states, request) ~= 'RUNNING' then return 'NOT_RUNNING' end
    redis.call('HINCRBY', running, owner, -1)
    redis.call('HSET', states, request, 'FINISHED')
    record('FINISH', request, owner, token)
    redis.call('HDEL', leases, request)
    redis.call('HINCRBY', slots, owner, -1)
    record('RELEASE', request, owner, token)
    -- A returned slot is immediately offered to the common priority queue.
    while redis.call('ZCARD', queue) > 0 do
        local instance = available()
        if not instance then break end
        local nextRequest = redis.call('ZRANGE', queue, 0, 0)[1]
        redis.call('ZREM', queue, nextRequest)
        -- The finishing request's unique token is namespaced by the queued request.
        grant(nextRequest, instance, token .. ':' .. nextRequest)
    end
    redis.call('PUBLISH', channel, 'DONE|' .. request)
    return 'FINISHED'
end
return redis.error_reply('Unknown action')
