<?php

declare(strict_types = 1);

namespace Pyz\Client\Redis\Cache;

interface KvCacheInterface
{
    public function get(string $key): ?string;

    public function set(string $key, string $value): void;

    public function delete(string $key): void;

    public function flush(): void;
}
