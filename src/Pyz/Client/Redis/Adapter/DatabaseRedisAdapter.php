<?php

/**
 * PoC: MariaDB-backed implementation of Spryker's low-level Redis adapter.
 * Sits UNDER the KeyPrefix + Compression + Loggable decorators, so it receives already-prefixed
 * keys and already-compressed (binary) values — it just persists opaque bytes keyed by string.
 * Replaces Valkey for the storage KV path without touching StorageRedis/sync/config.
 */

declare(strict_types = 1);

namespace Pyz\Client\Redis\Adapter;

use PDO;
use Pyz\Client\Redis\Cache\KvCacheInterface;
use Spryker\Client\Redis\Adapter\RedisAdapterInterface;

class DatabaseRedisAdapter implements RedisAdapterInterface
{
    protected ?PDO $pdo = null;

    /**
     * @var bool
     */
    protected static $tableEnsured = false;

    public function __construct(
        protected string $dsn,
        protected string $username,
        protected string $password,
        protected string $table = 'spy_kv_storage',
        protected ?KvCacheInterface $cache = null
    ) {
    }

    protected function pdo(): PDO
    {
        if ($this->pdo === null) {
            $this->connect();
        }

        return $this->pdo;
    }

    public function connect(): void
    {
        if ($this->pdo !== null) {
            return;
        }

        $this->pdo = new PDO($this->dsn, $this->username, $this->password, [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
            PDO::ATTR_EMULATE_PREPARES => false,
            PDO::ATTR_PERSISTENT => true,
        ]);

        if (!static::$tableEnsured) {
            $this->pdo->exec(
                "CREATE TABLE IF NOT EXISTS `{$this->table}` (
                    kv_key VARBINARY(255) NOT NULL,
                    kv_value LONGBLOB NOT NULL,
                    expire_at INT NULL,
                    PRIMARY KEY (kv_key)
                ) ENGINE=MyISAM DEFAULT CHARSET=binary",
            );
            static::$tableEnsured = true;
        }
    }

    public function disconnect(): void
    {
        $this->pdo = null;
    }

    public function isConnected(): bool
    {
        return $this->pdo !== null;
    }

    public function get(string $key): ?string
    {
        if ($this->cache !== null) {
            $cached = $this->cache->get($key);
            if ($cached !== null) {
                return $cached;
            }
        }

        $stmt = $this->pdo()->prepare(
            "SELECT kv_value FROM `{$this->table}` WHERE kv_key = ? AND (expire_at IS NULL OR expire_at > ?) LIMIT 1",
        );
        $stmt->execute([$key, time()]);
        $value = $stmt->fetchColumn();
        $result = $value === false ? null : (string)$value;

        if ($result !== null && $this->cache !== null) {
            $this->cache->set($key, $result);
        }

        return $result;
    }

    public function mget(array $keys): array
    {
        if ($keys === []) {
            return [];
        }

        $found = [];
        $missing = $keys;

        if ($this->cache !== null) {
            $missing = [];
            foreach ($keys as $key) {
                $cached = $this->cache->get($key);
                if ($cached !== null) {
                    $found[$key] = $cached;
                } else {
                    $missing[] = $key;
                }
            }
        }

        if ($missing !== []) {
            $placeholders = implode(',', array_fill(0, count($missing), '?'));
            $stmt = $this->pdo()->prepare(
                "SELECT kv_key, kv_value FROM `{$this->table}` WHERE kv_key IN ($placeholders) AND (expire_at IS NULL OR expire_at > ?)",
            );
            $stmt->execute([...array_values($missing), time()]);
            foreach ($stmt->fetchAll(PDO::FETCH_NUM) as $row) {
                $found[(string)$row[0]] = (string)$row[1];
                if ($this->cache !== null) {
                    $this->cache->set((string)$row[0], (string)$row[1]);
                }
            }
        }

        // Preserve request order, null for missing keys (predis MGET contract).
        $result = [];
        foreach ($keys as $key) {
            $result[] = $found[$key] ?? null;
        }

        return $result;
    }

    public function set(string $key, string $value, ?string $expireResolution = null, ?int $expireTTL = null, ?string $flag = null): bool
    {
        $expireAt = $this->resolveExpireAt($expireResolution, $expireTTL);
        $this->upsert([$key => $value], $expireAt);

        if ($this->cache !== null) {
            $this->cache->delete($key);
        }

        return true;
    }

    public function setex(string $key, int $seconds, string $value): bool
    {
        $this->upsert([$key => $value], time() + $seconds);

        if ($this->cache !== null) {
            $this->cache->delete($key);
        }

        return true;
    }

    public function mset(array $dictionary): bool
    {
        if ($dictionary === []) {
            return true;
        }

        $this->upsert($dictionary, null);

        if ($this->cache !== null) {
            foreach (array_keys($dictionary) as $key) {
                $this->cache->delete((string)$key);
            }
        }

        return true;
    }

    public function del(array $keys): int
    {
        if ($keys === []) {
            return 0;
        }

        $placeholders = implode(',', array_fill(0, count($keys), '?'));
        $stmt = $this->pdo()->prepare("DELETE FROM `{$this->table}` WHERE kv_key IN ($placeholders)");
        $stmt->execute(array_values($keys));

        if ($this->cache !== null) {
            foreach ($keys as $key) {
                $this->cache->delete((string)$key);
            }
        }

        return $stmt->rowCount();
    }

    public function keys(string $pattern): array
    {
        $stmt = $this->pdo()->prepare("SELECT kv_key FROM `{$this->table}` WHERE kv_key LIKE ?");
        $stmt->execute([$this->globToLike($pattern)]);

        return array_map('strval', $stmt->fetchAll(PDO::FETCH_COLUMN));
    }

    public function scan(int $cursor, array $options): array
    {
        $match = $options['MATCH'] ?? $options['match'] ?? '*';
        $count = (int)($options['COUNT'] ?? $options['count'] ?? 1000);
        $count = $count > 0 ? $count : 1000;

        $stmt = $this->pdo()->prepare(
            "SELECT kv_key FROM `{$this->table}` WHERE kv_key LIKE ? ORDER BY kv_key LIMIT ? OFFSET ?",
        );
        $stmt->bindValue(1, $this->globToLike((string)$match), PDO::PARAM_STR);
        $stmt->bindValue(2, $count, PDO::PARAM_INT);
        $stmt->bindValue(3, $cursor, PDO::PARAM_INT);
        $stmt->execute();

        $keys = array_map('strval', $stmt->fetchAll(PDO::FETCH_COLUMN));
        // Seek-cursor emulation: advance by page; 0 signals iteration complete (Redis SCAN contract).
        $nextCursor = count($keys) < $count ? 0 : $cursor + $count;

        return [$nextCursor, $keys];
    }

    public function dbSize(): int
    {
        return (int)$this->pdo()->query("SELECT COUNT(*) FROM `{$this->table}`")->fetchColumn();
    }

    public function flushDb(): void
    {
        $this->pdo()->exec("TRUNCATE TABLE `{$this->table}`");

        if ($this->cache !== null) {
            $this->cache->flush();
        }
    }

    public function incr(string $key): int
    {
        $pdo = $this->pdo();
        $pdo->beginTransaction();
        try {
            $stmt = $pdo->prepare("SELECT kv_value FROM `{$this->table}` WHERE kv_key = ? FOR UPDATE");
            $stmt->execute([$key]);
            $current = $stmt->fetchColumn();
            $next = ((int)$current) + 1;
            $this->upsert([$key => (string)$next], null);
            $pdo->commit();
        } catch (\Throwable $e) {
            $pdo->rollBack();

            throw $e;
        }

        if ($this->cache !== null) {
            $this->cache->delete($key);
        }

        return $next;
    }

    public function eval(string $script, int $numKeys, array $keysOrArgs): bool
    {
        // Lua scripts are used by session locking / security-blocker, never by the storage KV path
        // this adapter is scoped to. No-op success keeps callers safe if ever hit on a single node.
        return true;
    }

    public function info(?string $section = null): array
    {
        return [
            'Server' => ['redis_version' => '0.0.0-mariadb-kv-poc'],
            'Keyspace' => ['db0' => sprintf('keys=%d,expires=0,avg_ttl=0', $this->dbSize())],
        ];
    }

    /**
     * @param array<string, string> $dictionary
     */
    protected function upsert(array $dictionary, ?int $expireAt): void
    {
        $rows = [];
        $params = [];
        foreach ($dictionary as $key => $value) {
            $rows[] = '(?, ?, ?)';
            $params[] = (string)$key;
            $params[] = (string)$value;
            $params[] = $expireAt;
        }

        $sql = "INSERT INTO `{$this->table}` (kv_key, kv_value, expire_at) VALUES "
            . implode(',', $rows)
            . ' ON DUPLICATE KEY UPDATE kv_value = VALUES(kv_value), expire_at = VALUES(expire_at)';

        $this->pdo()->prepare($sql)->execute($params);
    }

    protected function resolveExpireAt(?string $expireResolution, ?int $expireTTL): ?int
    {
        if ($expireTTL === null || $expireResolution === null) {
            return null;
        }

        $seconds = strtolower($expireResolution) === 'px' ? (int)($expireTTL / 1000) : $expireTTL;

        return time() + $seconds;
    }

    protected function globToLike(string $pattern): string
    {
        // Redis glob -> SQL LIKE. Escape existing LIKE wildcards, then map * -> %, ? -> _.
        $escaped = str_replace(['%', '_'], ['\%', '\_'], $pattern);

        return strtr($escaped, ['*' => '%', '?' => '_']);
    }
}
