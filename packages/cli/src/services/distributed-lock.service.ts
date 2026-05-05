import { Logger } from '@n8n/backend-common';
import { Service } from '@n8n/di';
import { randomUUID } from 'node:crypto';

import { RedisClientService } from '@/services/redis-client.service';

export interface LockOptions {
	ttl?: number;
	acquireTimeout?: number;
	retryInterval?: number;
}

export interface Lock {
	key: string;
	value: string;
	release: () => Promise<void>;
}

const DEFAULT_LOCK_TTL = 30_000;
const DEFAULT_ACQUIRE_TIMEOUT = 10_000;
const DEFAULT_RETRY_INTERVAL = 100;

/**
 * Lua script for atomic lock release.
 * Only releases the lock if the value matches (prevents releasing another caller's lock).
 */
const UNLOCK_SCRIPT = `
	if redis.call("GET", KEYS[1]) == ARGV[1] then
		return redis.call("DEL", KEYS[1])
	else
		return 0
	end
`;

@Service()
export class DistributedLockService {
	constructor(
		private readonly logger: Logger,
		private readonly redisClientService: RedisClientService,
	) {}

	/**
	 * Try to acquire a lock without blocking.
	 * Returns null if the lock is not available.
	 */
	async tryAcquire(resource: string, options?: LockOptions): Promise<Lock | null> {
		const ttl = options?.ttl ?? DEFAULT_LOCK_TTL;
		const lockValue = randomUUID();

		let redis: ReturnType<typeof this.redisClientService.createClient> | undefined;

		try {
			redis = this.redisClientService.createClient({
				type: 'subscriber',
				extraOptions: { lazyConnect: true },
			});

			await redis.connect();

			const result = await redis.set(resource, lockValue, 'PX', ttl, 'NX');

			if (result === 'OK') {
				this.logger.debug(`Acquired lock for resource: ${resource}`);

				const release = async () => {
					try {
						if (redis) {
							await redis.eval(UNLOCK_SCRIPT, 1, resource, lockValue);
							this.logger.debug(`Released lock for resource: ${resource}`);
						}
					} catch (error) {
						this.logger.warn(`Failed to release lock for resource: ${resource}`, { error });
					} finally {
						if (redis) {
							redis.disconnect(false);
						}
					}
				};

				return { key: resource, value: lockValue, release };
			}

			redis.disconnect(false);
			return null;
		} catch (error) {
			this.logger.warn(`Failed to acquire lock for resource: ${resource}`, { error });
			if (redis) {
				try {
					redis.disconnect(false);
				} catch {
					// ignore
				}
			}
			throw error;
		}
	}

	/**
	 * Acquire a lock, blocking until it becomes available or timeout.
	 * Throws an error if timeout is reached.
	 */
	async acquire(resource: string, options?: LockOptions): Promise<Lock> {
		const acquireTimeout = options?.acquireTimeout ?? DEFAULT_ACQUIRE_TIMEOUT;
		const retryInterval = options?.retryInterval ?? DEFAULT_RETRY_INTERVAL;

		const startTime = Date.now();

		while (Date.now() - startTime < acquireTimeout) {
			const lock = await this.tryAcquire(resource, options);
			if (lock) {
				return lock;
			}

			await this.sleep(retryInterval);
		}

		throw new Error(`Timeout acquiring lock for resource: ${resource} after ${acquireTimeout}ms`);
	}

	/**
	 * Execute a function while holding a lock.
	 * The lock is automatically released when the function completes.
	 */
	async executeWithLock<T>(
		resource: string,
		fn: () => Promise<T>,
		options?: LockOptions,
	): Promise<T> {
		const lock = await this.acquire(resource, options);

		try {
			return await fn();
		} finally {
			await lock.release();
		}
	}

	/**
	 * Try to execute a function while holding a lock.
	 * Returns null if the lock cannot be acquired immediately.
	 */
	async tryExecuteWithLock<T>(
		resource: string,
		fn: () => Promise<T>,
		options?: LockOptions,
	): Promise<T | null> {
		const lock = await this.tryAcquire(resource, options);

		if (!lock) {
			return null;
		}

		try {
			return await fn();
		} finally {
			await lock.release();
		}
	}

	/**
	 * Release a lock using Lua script for atomicity.
	 * @deprecated Use the release function returned by acquire/tryAcquire instead.
	 */
	async release(lockKey: string, lockValue: string): Promise<void> {
		let redis: ReturnType<typeof this.redisClientService.createClient> | undefined;

		try {
			redis = this.redisClientService.createClient({
				type: 'subscriber',
				extraOptions: { lazyConnect: true },
			});

			await redis.connect();
			await redis.eval(UNLOCK_SCRIPT, 1, lockKey, lockValue);
			this.logger.debug(`Released lock: ${lockKey}`);
		} catch (error) {
			this.logger.warn(`Failed to release lock: ${lockKey}`, { error });
		} finally {
			if (redis) {
				redis.disconnect(false);
			}
		}
	}

	private sleep(ms: number): Promise<void> {
		return new Promise((resolve) => setTimeout(resolve, ms));
	}
}
