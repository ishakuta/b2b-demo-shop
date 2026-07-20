<?php

/**
 * Phase 6 wiring: return the MariaDB StoragePlugin when the KV flag is 'mariadb-plugin',
 * else stock StorageRedisPlugin (Valkey). Same flag-file mechanism as the adapter branch.
 */

declare(strict_types = 1);

namespace Pyz\Client\Storage;

use Pyz\Client\StorageMariaDb\Plugin\StorageMariaDbPlugin;
use Spryker\Client\Storage\StorageDependencyProvider as SprykerStorageDependencyProvider;
use Spryker\Client\StorageExtension\Dependency\Plugin\StoragePluginInterface;
use Spryker\Client\StorageRedis\Plugin\StorageRedisPlugin;

class StorageDependencyProvider extends SprykerStorageDependencyProvider
{
    protected function getStoragePlugin(): ?StoragePluginInterface
    {
        return $this->resolveBackend() === 'mariadb-plugin'
            ? new StorageMariaDbPlugin()
            : new StorageRedisPlugin();
    }

    protected function resolveBackend(): string
    {
        $backend = getenv('SPRYKER_KV_BACKEND') ?: '';
        if ($backend === '') {
            $flag = dirname(__DIR__, 4) . '/config/Zed/kv_poc.flag';
            if (is_file($flag)) {
                $backend = trim((string)(file($flag, FILE_IGNORE_NEW_LINES)[0] ?? ''));
            }
        }

        return $backend ?: 'valkey';
    }
}
