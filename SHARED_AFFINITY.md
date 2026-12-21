# Sharing successful routes between gateways

Set `STICKY_REDIS_ADDR` to the private Redis `host:port` on each node. Provide the raw Redis password without a trailing newline as the systemd credential `sticky-password`. Use a trusted local network or encrypted tunnel. This client uses Redis database 0 and the default Redis user. It needs GET and SET on `sub:failover:home:v1:*`. Leave `redis_url` unset to keep health, cooldowns, failure marks and scoring local. Restart the gateway to change the connection settings.

```ini
[Service]
Environment=STICKY_REDIS_ADDR=127.0.0.1:26379
LoadCredential=sticky-password:/etc/failover/sticky-password
```

Use identical channel names and gateway caller identities on all nodes. For eligible multi-channel requests, the gateway reads one scoped conversation key before planning. Local admission, cooldowns, previous failures and `sticky_margin` still apply. Each successful delivery writes the channel name with `sticky_ttl`. The last successful write wins. Overlapping requests may choose different channels before either completes. This does not synchronize provider prompt caches.

A failed read uses the local last delivery. A missing key means there is no shared preference. A failed write leaves the local result intact. The next successful Redis lookup takes precedence. The time budget is 150 ms per operation. Inspect `failover_shared_home_total` on the authenticated metrics endpoint for `hit`, `miss`, `write`, `read_error` and `write_error`. The sticky admin list shows local observations only. To revert to local routing, remove the environment setting and credential directive and restart one idle gateway at a time. Existing Redis records expire automatically.
