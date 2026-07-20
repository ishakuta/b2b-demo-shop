<?php

/**
 * Phase 6 variant (original idea): replace Valkey at the StoragePluginInterface level.
 * Backs the same spy_kv_storage MyISAM table with inline PDO. Compare vs the RedisAdapter approach.
 *
 * NOTE vs adapter: this bypasses StorageRedis' key-prefix + compression decorators, so this plugin
 * owns those concerns. For the PoC we keep keys verbatim (dedicated table, self-consistent) and
 * compression off (matches the stock config where SPRYKER_KEY_VALUE_COMPRESSING_ENABLED is unset).
 */

declare(strict_types = 1);

namespace Pyz\Client\StorageMariaDb\Plugin;

use Generated\Shared\Transfer\StorageScanResultTransfer;
use PDO;
use Spryker\Client\Kernel\AbstractPlugin;
use Spryker\Client\StorageExtension\Dependency\Plugin\StoragePluginInterface;
use Spryker\Client\StorageExtension\Dependency\Plugin\StorageScanPluginInterface;

class StorageMariaDbPlugin extends AbstractPlugin implements StoragePluginInterface, StorageScanPluginInterface
{
    protected static ?PDO $pdo = null;
    protected static bool $tableEnsured = false;
    protected string $table = 'spy_kv_storage';
    protected array $accessStats = ['count' => ['read' => 0, 'write' => 0], 'keys' => ['read' => [], 'write' => []]];

    protected function pdo(): PDO
    {
        if (static::$pdo === null) {
            $host = getenv('SPRYKER_DB_HOST') ?: 'database';
            $port = getenv('SPRYKER_DB_PORT') ?: '3306';
            $db = getenv('SPRYKER_DB_DATABASE') ?: 'eu-docker';
            $user = getenv('SPRYKER_DB_USERNAME') ?: 'spryker';
            $pass = getenv('SPRYKER_DB_PASSWORD') ?: 'secret';
            static::$pdo = new PDO("mysql:host=$host;port=$port;dbname=$db", $user, $pass, [
                PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
                PDO::ATTR_EMULATE_PREPARES => false,
                PDO::ATTR_PERSISTENT => true,
            ]);
            if (!static::$tableEnsured) {
                static::$pdo->exec("CREATE TABLE IF NOT EXISTS `{$this->table}` (kv_key VARBINARY(255) NOT NULL, kv_value LONGBLOB NOT NULL, expire_at INT NULL, PRIMARY KEY (kv_key)) ENGINE=MyISAM DEFAULT CHARSET=binary");
                static::$tableEnsured = true;
            }
        }

        return static::$pdo;
    }

    public function set(string $key, string $value, ?int $ttl = null): void
    {
        $exp = $ttl !== null ? time() + $ttl : null;
        $this->pdo()->prepare("INSERT INTO `{$this->table}` (kv_key,kv_value,expire_at) VALUES (?,?,?) ON DUPLICATE KEY UPDATE kv_value=VALUES(kv_value),expire_at=VALUES(expire_at)")->execute([$key, $value, $exp]);
    }

    public function setMulti(array $items): void
    {
        if (!$items) {
            return;
        }
        foreach (array_chunk($items, 500, true) as $chunk) {
            $rows = [];
            $params = [];
            foreach ($chunk as $k => $v) {
                $rows[] = '(?,?,NULL)';
                $params[] = (string)$k;
                $params[] = is_scalar($v) ? (string)$v : (string)json_encode($v);
            }
            $this->pdo()->prepare("INSERT INTO `{$this->table}` (kv_key,kv_value,expire_at) VALUES " . implode(',', $rows) . " ON DUPLICATE KEY UPDATE kv_value=VALUES(kv_value)")->execute($params);
        }
    }

    public function get(string $key)
    {
        $st = $this->pdo()->prepare("SELECT kv_value FROM `{$this->table}` WHERE kv_key=? AND (expire_at IS NULL OR expire_at>?) LIMIT 1");
        $st->execute([$key, time()]);
        $v = $st->fetchColumn();
        if ($v === false) {
            return null;
        }
        $decoded = json_decode((string)$v, true);

        return json_last_error() === JSON_ERROR_SYNTAX ? (string)$v : $decoded;
    }

    public function getMulti(array $keys): array
    {
        if (!$keys) {
            return [];
        }
        $ph = implode(',', array_fill(0, count($keys), '?'));
        $st = $this->pdo()->prepare("SELECT kv_key,kv_value FROM `{$this->table}` WHERE kv_key IN ($ph) AND (expire_at IS NULL OR expire_at>?)");
        $st->execute([...array_values($keys), time()]);
        $found = [];
        foreach ($st->fetchAll(PDO::FETCH_NUM) as $r) {
            $found[(string)$r[0]] = (string)$r[1];
        }
        // StorageClient merges getMulti() results against 'kv:'-prefixed keys (Service::KV_PREFIX),
        // so return prefixed keys — raw (unmapped) keys would be dropped. Values stay raw JSON strings
        // (StorageClient decodes them), matching StorageRedisWrapper::getMulti.
        $out = [];
        foreach ($keys as $k) {
            $out['kv:' . $k] = $found[$k] ?? null;
        }

        return $out;
    }

    public function delete(string $key): int
    {
        $st = $this->pdo()->prepare("DELETE FROM `{$this->table}` WHERE kv_key=?");
        $st->execute([$key]);

        return $st->rowCount();
    }

    public function deleteMulti(array $keys): int
    {
        if (!$keys) {
            return 0;
        }
        $ph = implode(',', array_fill(0, count($keys), '?'));
        $st = $this->pdo()->prepare("DELETE FROM `{$this->table}` WHERE kv_key IN ($ph)");
        $st->execute(array_values($keys));

        return $st->rowCount();
    }

    public function deleteAll(): int
    {
        $n = $this->getCountItems();
        $this->pdo()->exec("TRUNCATE TABLE `{$this->table}`");

        return $n;
    }

    public function getStats(): array
    {
        return ['count' => $this->getCountItems()];
    }

    public function getAllKeys(): array
    {
        return array_map('strval', $this->pdo()->query("SELECT kv_key FROM `{$this->table}`")->fetchAll(PDO::FETCH_COLUMN));
    }

    public function getKeys(string $pattern): array
    {
        $like = strtr(str_replace(['%', '_'], ['\%', '\_'], $pattern), ['*' => '%', '?' => '_']);
        $st = $this->pdo()->prepare("SELECT kv_key FROM `{$this->table}` WHERE kv_key LIKE ?");
        $st->execute([$like]);

        return array_map('strval', $st->fetchAll(PDO::FETCH_COLUMN));
    }

    public function scanKeys(string $pattern, int $limit, ?int $cursor = 0): StorageScanResultTransfer
    {
        $like = strtr(str_replace(['%', '_'], ['\%', '\_'], $pattern), ['*' => '%', '?' => '_']);
        $st = $this->pdo()->prepare("SELECT kv_key FROM `{$this->table}` WHERE kv_key LIKE ? ORDER BY kv_key LIMIT ? OFFSET ?");
        $st->bindValue(1, $like, PDO::PARAM_STR);
        $st->bindValue(2, $limit, PDO::PARAM_INT);
        $st->bindValue(3, (int)$cursor, PDO::PARAM_INT);
        $st->execute();
        $keys = array_map('strval', $st->fetchAll(PDO::FETCH_COLUMN));
        $next = count($keys) < $limit ? 0 : (int)$cursor + $limit;

        return (new StorageScanResultTransfer())->setCursor($next)->setKeys($keys);
    }

    public function resetAccessStats(): void
    {
        $this->accessStats = ['count' => ['read' => 0, 'write' => 0], 'keys' => ['read' => [], 'write' => []]];
    }

    public function getAccessStats(): array
    {
        return $this->accessStats;
    }

    public function getCountItems(): int
    {
        return (int)$this->pdo()->query("SELECT COUNT(*) FROM `{$this->table}`")->fetchColumn();
    }

    public function setDebug(bool $debug): void
    {
    }
}
