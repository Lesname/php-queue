<?php

declare(strict_types=1);

namespace LesQueue\Config;

use NoDiscard;
use LesQueue\Queue;
use LesQueue\DbalQueue;
use LesQueue\PgsqlQueue;
use LesQueue\Config\Factory\DbalQueueFactory;
use LesQueue\Config\Factory\PgsqlQueueFactory;

/**
 * @psalm-immutable
 */
final class ConfigProvider
{
    /**
     * @param class-string<Queue> $useQueue
     *
     * @psalm-pure
     */
    public function __construct(private readonly string $useQueue)
    {}

    /**
     * @return array<string, mixed>
     *
     * @psalm-mutation-free
     */
    #[NoDiscard]
    public function __invoke(): array
    {
        return [
            'dependencies' => [
                'aliases' => [
                    Queue::class => $this->useQueue,
                ],
                'factories' => [
                    DbalQueue::class => DbalQueueFactory::class,
                    PgsqlQueue::class => PgsqlQueueFactory::class,
                ],
            ],
        ];
    }
}
