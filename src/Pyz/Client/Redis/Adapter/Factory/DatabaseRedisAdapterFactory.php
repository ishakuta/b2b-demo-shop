<?php

/**
 * Routes the storage connection (matched by Redis DB index) to the MariaDB adapter; every other
 * connection (US storage, sessions, security-blocker) falls back to the stock predis path.
 * Extends PredisAdapterFactory so the compression/loggable/key-prefix decorators wrap our adapter.
 */

declare(strict_types = 1);

namespace Pyz\Client\Redis\Adapter\Factory;

use Generated\Shared\Transfer\RedisConfigurationTransfer;
use Pyz\Client\Redis\Adapter\DatabaseRedisAdapter;
use Pyz\Client\Redis\Cache\ApcuKvCache;
use Pyz\Client\Redis\Cache\KvCacheInterface;
use Spryker\Client\Redis\Adapter\Factory\PredisAdapterFactory;
use Spryker\Client\Redis\Adapter\RedisAdapterInterface;
use Spryker\Client\Redis\Compressor\CompressorInterface;
use Spryker\Client\Redis\RedisConfig;
use Spryker\Shared\Redis\Dependency\Service\RedisToUtilEncodingServiceInterface;

class DatabaseRedisAdapterFactory extends PredisAdapterFactory
{
    public function __construct(
        RedisConfig $redisConfig,
        RedisToUtilEncodingServiceInterface $utilEncodingService,
        CompressorInterface $compressor,
        protected int $storageDbIndex,
        protected string $dsn,
        protected string $username,
        protected string $password,
        protected string $table,
        protected string $cacheMode
    ) {
        parent::__construct($redisConfig, $utilEncodingService, $compressor);
    }

    protected function createVersionAgnosticAdapter(RedisConfigurationTransfer $redisConfigurationTransfer): RedisAdapterInterface
    {
        $database = $redisConfigurationTransfer->getConnectionCredentials()?->getDatabase();

        if ($database === $this->storageDbIndex) {
            return new DatabaseRedisAdapter(
                $this->dsn,
                $this->username,
                $this->password,
                $this->table,
                $this->createCache(),
            );
        }

        return parent::createVersionAgnosticAdapter($redisConfigurationTransfer);
    }

    protected function createCache(): ?KvCacheInterface
    {
        return match ($this->cacheMode) {
            'apcu', 'apcu+fs' => new ApcuKvCache(),
            default => null,
        };
    }
}
