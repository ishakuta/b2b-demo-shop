<?php

/**
 * PoC toggle: route the storage connection to MariaDB when the KV backend flag is 'mariadb',
 * else behave exactly like stock Spryker (predis -> Valkey).
 *
 * Backend + cache mode are read from a flag file on the (bind-mounted) filesystem so A/B switching
 * needs no container restart. Env vars SPRYKER_KV_BACKEND / SPRYKER_KV_CACHE override the file.
 * Flag file: <app-root>/config/Zed/kv_poc.flag  (line 1: backend, line 2: cache mode)
 */

declare(strict_types = 1);

namespace Pyz\Client\Redis;

use Pyz\Client\Redis\Adapter\Factory\DatabaseRedisAdapterFactory;
use Spryker\Client\Redis\Adapter\Factory\RedisAdapterFactoryInterface;
use Spryker\Client\Redis\RedisFactory as SprykerRedisFactory;

class RedisFactory extends SprykerRedisFactory
{
    /**
     * @var array<string, string>|null
     */
    protected static $flagCache = null;

    public function createRedisAdapterFactory(): RedisAdapterFactoryInterface
    {
        $flag = $this->resolveFlag();

        if ($flag['backend'] !== 'mariadb') {
            return parent::createRedisAdapterFactory();
        }

        return new DatabaseRedisAdapterFactory(
            $this->getConfig(),
            $this->getUtilEncodingService(),
            $this->createCompressor(),
            (int)(getenv('SPRYKER_KV_DB_INDEX') ?: 1),
            $this->resolveDsn(),
            getenv('SPRYKER_KV_DB_USERNAME') ?: (getenv('SPRYKER_DB_USERNAME') ?: 'spryker'),
            getenv('SPRYKER_KV_DB_PASSWORD') ?: (getenv('SPRYKER_DB_PASSWORD') ?: 'secret'),
            getenv('SPRYKER_KV_DB_TABLE') ?: 'spy_kv_storage',
            $flag['cache'],
        );
    }

    /**
     * @return array<string, string>
     */
    protected function resolveFlag(): array
    {
        if (static::$flagCache !== null) {
            return static::$flagCache;
        }

        $backend = getenv('SPRYKER_KV_BACKEND') ?: '';
        $cache = getenv('SPRYKER_KV_CACHE') ?: '';

        if ($backend === '' || $cache === '') {
            $flagFile = dirname(__DIR__, 4) . '/config/Zed/kv_poc.flag';
            if (is_file($flagFile)) {
                $lines = array_map('trim', file($flagFile, FILE_IGNORE_NEW_LINES) ?: []);
                $backend = $backend ?: ($lines[0] ?? '');
                $cache = $cache ?: ($lines[1] ?? '');
            }
        }

        return static::$flagCache = [
            'backend' => $backend ?: 'valkey',
            'cache' => $cache ?: 'none',
        ];
    }

    protected function resolveDsn(): string
    {
        $host = getenv('SPRYKER_KV_DB_HOST') ?: (getenv('SPRYKER_DB_HOST') ?: 'database');
        $port = getenv('SPRYKER_KV_DB_PORT') ?: (getenv('SPRYKER_DB_PORT') ?: '3306');
        $db = getenv('SPRYKER_KV_DB_DATABASE') ?: (getenv('SPRYKER_DB_DATABASE') ?: 'eu-docker');

        return sprintf('mysql:host=%s;port=%s;dbname=%s', $host, $port, $db);
    }
}
