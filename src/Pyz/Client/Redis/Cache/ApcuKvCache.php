<?php

/**
 * In-process (APCu) read-through cache for the MariaDB KV adapter.
 * Short TTL so P&S updates propagate; write-through invalidation on set/del keeps it correct.
 */

declare(strict_types = 1);

namespace Pyz\Client\Redis\Cache;

class ApcuKvCache implements KvCacheInterface
{
    protected bool $enabled;

    public function __construct(protected int $ttlSeconds = 120, protected string $prefix = 'kvpoc:')
    {
        $this->enabled = function_exists('apcu_enabled') && apcu_enabled();
    }

    public function get(string $key): ?string
    {
        if (!$this->enabled) {
            return null;
        }
        $ok = false;
        $value = apcu_fetch($this->prefix . $key, $ok);

        return $ok ? (string)$value : null;
    }

    public function set(string $key, string $value): void
    {
        if ($this->enabled) {
            apcu_store($this->prefix . $key, $value, $this->ttlSeconds);
        }
    }

    public function delete(string $key): void
    {
        if ($this->enabled) {
            apcu_delete($this->prefix . $key);
        }
    }

    public function flush(): void
    {
        if ($this->enabled) {
            apcu_clear_cache();
        }
    }
}
