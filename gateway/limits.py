RATE_LIMIT = """
local now = redis.call('TIME')
local window = math.floor(tonumber(now[1]) / 60)
local key = KEYS[1]
local current = redis.call('HGET', key, 'window')
if current ~= tostring(window) then
    redis.call('HSET', key, 'window', window, 'count', 0)
end
local count = redis.call('HINCRBY', key, 'count', 1)
local remaining = 60 - tonumber(now[1]) % 60
redis.call('EXPIRE', key, remaining + 1)
if count > tonumber(ARGV[1]) then return remaining end
return 0
"""


async def retry_after(redis, tenant, rpm):
    return await redis.eval(RATE_LIMIT, 1, f"gateway:limit:{tenant}", rpm)
