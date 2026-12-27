#!/bin/sh
set -eu
test -n "$REDIS_PASSWORD" && test -n "$API_REDIS_PASSWORD"
test "$REDIS_PASSWORD" != "$API_REDIS_PASSWORD"
umask 077
fetcher_hash=$(printf '%s' "$REDIS_PASSWORD" | sha256sum | cut -d ' ' -f 1)
api_hash=$(printf '%s' "$API_REDIS_PASSWORD" | sha256sum | cut -d ' ' -f 1)
printf 'user default on #%s ~fetcher:origin:* -@all +ping +eval +time +hget +hset +hincrby +pexpire +pttl\n' "$fetcher_hash" > /tmp/redis-users.acl
printf 'user api on #%s ~api:rate:* -@all +ping +eval +time +hget +hset +hincrby +hdel +zadd +zscore +zcard +zrange +zrem +pexpire\n' "$api_hash" >> /tmp/redis-users.acl
exec redis-server --appendonly yes --maxmemory-policy noeviction --aclfile /tmp/redis-users.acl
