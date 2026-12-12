<?php
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Yury Kirsanov - see ../../LICENSE

namespace Perfcached\Symfony;

use Psr\Log\LogLevel;
use Symfony\Component\Cache\Adapter\AbstractAdapter;
use Symfony\Component\Cache\Marshaller\DefaultMarshaller;
use Symfony\Component\Cache\Marshaller\MarshallerInterface;

/**
 * A Symfony cache pool on a perfcached collection.  Items are marshalled as for
 * RedisAdapter.  A value over a record's limit is not stored: Symfony would read
 * that as a later miss and run the callback every time, so it is logged as an error.
 */
class PerfcachedAdapter extends AbstractAdapter
{
    /** The largest record, less its 28-byte header: key and value together fit this */
    public const MAX_KEY_AND_VALUE = 262052;

    /** The longest key the extension takes: Symfony hashes a longer id down to this */
    public const MAX_ID_LENGTH = 4096;

    /** Keys listed and deleted per pass of clear() */
    private const CLEAR_BATCH = 10000;

    /** keys() takes &$complete from extension 0.2.0 on */
    private static ?bool $keysComplete = null;

    private \Perfcached $client;
    private string $collection;
    private MarshallerInterface $marshaller;

    public function __construct(\Perfcached $client, string $collection, string $namespace = '',
        int $defaultLifetime = 0, ?MarshallerInterface $marshaller = null)
    {
        $this->client = $client;
        $this->collection = $collection;
        $this->marshaller = $marshaller ?? new DefaultMarshaller();
        $this->maxIdLength = self::MAX_ID_LENGTH;
        parent::__construct($namespace, $defaultLifetime);
    }

    protected function doFetch(array $ids): iterable
    {
        if (!$ids) {
            return [];
        }
        try {
            try {
                $got = $this->client->mget($this->collection, array_values($ids));
            } catch (\PerfcachedUnavailableException $e) {
                // the only node holding a key is silent (an extension that knows the class): asked again it is
                // refused again, so its keys are misses for now - the rest read one by one
                $got = $this->unavailable($ids, $e);
            } catch (\PerfcachedRefusedException $e) {
                // a node did not answer in time, which is no miss: once more
                $got = $this->client->mget($this->collection, array_values($ids));
            }
        } catch (\PerfcachedUnavailableException $e) {
            $got = $this->unavailable($ids, $e);
        } catch (\ValueError $e) {
            throw self::refused($e);
        }
        $out = [];
        foreach ($got as $id => $value) {
            if ($value !== null) {
                $out[$id] = $this->marshaller->unmarshall($value);
            }
        }
        return $out;
    }

    protected function doHave(string $id): bool
    {
        try {
            return $this->client->exists($this->collection, $id);
        } catch (\ValueError $e) {
            throw self::refused($e);
        }
    }

    protected function doClear(string $namespace): bool
    {
        $whole = true;
        do {
            // S498: the server's glob reads \ * ? [ ] - the namespace's own are literal
            $match = addcslashes($namespace, '\\*?[]') . '*';
            $complete = null;
            if (self::$keysComplete ??= version_compare(phpversion('perfcached') ?: '0', '0.2.0', '>=')) {
                $ids = $this->client->keys($this->collection, $match, self::CLEAR_BATCH, $complete);
            } else {
                // an extension before 0.2.0 cannot say whether the listing was complete
                $ids = $this->client->keys($this->collection, $match, self::CLEAR_BATCH);
            }
            $whole = $whole && $complete !== false;
            foreach ($ids as $id) {
                $this->client->del($this->collection, $id);
            }
        } while (count($ids) >= self::CLEAR_BATCH);
        if (!$whole) {
            // a sharded collection: the node lists its own share, the other nodes' keys stay (up or down)
            $this->log(LogLevel::WARNING, sprintf('perfcached: clear() of "%s" reached only the connected'
                . ' node\'s keys - the collection is sharded, the other nodes (up or down) still hold theirs',
                $this->collection));
        }
        return $whole;
    }

    protected function doDelete(array $ids): bool
    {
        try {
            foreach ($ids as $id) {
                $this->client->del($this->collection, $id);
            }
        } catch (\ValueError $e) {
            throw self::refused($e);
        }
        return true;
    }

    protected function doSave(array $values, int $lifetime): array|bool
    {
        $failed = [];
        $values = $this->marshaller->marshall($values, $failed);
        foreach ($values as $id => $value) {
            $size = strlen($id) + strlen($value);
            if ($size > self::MAX_KEY_AND_VALUE) {
                $this->tooBig($id, $size);
                $failed[] = $id;
                continue;
            }
            try {
                $this->client->set($this->collection, $id, $value, max(0, $lifetime));
            } catch (\PerfcachedException|\ValueError $e) {
                $this->log(LogLevel::ERROR, sprintf('perfcached: key "%s" of %d bytes not stored: %s',
                    $id, $size, $e->getMessage()));
                $failed[] = $id;
            }
        }
        return $failed ?: true;
    }

    // each id on its own, a silent node's keys as misses - logged once, as a run of misses is
    // the callback recomputing values the cache would have held
    private function unavailable(array $ids, \PerfcachedException $first): array
    {
        $got = [];
        $silent = 0;
        foreach (array_values($ids) as $id) {
            try {
                $got[$id] = $this->client->get($this->collection, $id);
            } catch (\PerfcachedUnavailableException $e) {
                $got[$id] = null;
                $silent++;
            }
        }
        $this->log(LogLevel::WARNING, sprintf('perfcached: %d of %d key(s) of "%s" read as misses - %s',
            $silent, count($ids), $this->collection, $first->getMessage()));
        return $got;
    }

    // an id the extension refuses (a NUL byte in it) is a ValueError, an \Error that
    // AbstractAdapter's catch (\Exception) blocks pass by: as an exception it is a logged miss
    private static function refused(\ValueError $e): \PerfcachedException
    {
        return new \PerfcachedArgumentException('perfcached: ' . $e->getMessage(), 6, $e);
    }

    private function tooBig(string $id, int $size): void
    {
        $this->log(LogLevel::ERROR, sprintf('perfcached: key "%s" of %d bytes not stored: over the %d a record holds,'
            . ' so every read of it is a miss - split the value', $id, $size, self::MAX_KEY_AND_VALUE));
    }

    // no logger set is no reason to go unheard: this one is a bug in the caller
    private function log(string $level, string $message): void
    {
        if (isset($this->logger)) {
            $this->logger->log($level, $message);
        } else {
            error_log($message);
        }
    }
}
