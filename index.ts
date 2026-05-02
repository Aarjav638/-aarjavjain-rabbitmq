import amqp, {
    Channel, ConsumeMessage
} from 'amqplib';
import { Connection, ConnectOptions, ConsumeEventOptions, ConsumeOptions, PublishEventOptions, PublishQueueOptions, RabbitConfig } from './types';



class RabbitMQ {
    private config: RabbitConfig;
    private connection?: Connection | undefined;
    private channel?: Channel | undefined;
    private connectPromise?: Promise<void> | undefined;

    constructor(config: RabbitConfig) {
        this.config = config;
    }

    private get serviceName() {
        return this.config.serviceName || 'Service';
    }

    private ensureChannel(): Channel {
        if (!this.channel) {
            throw new Error(
                `${this.serviceName}: Channel not found. Call connect() first.`
            );
        }

        return this.channel;
    }

    private attachConnectionListeners() {
        if (!this.connection) return;

        this.connection.on('close', () => {
            console.warn(`${this.serviceName}: RabbitMQ connection closed`);
            this.connection = undefined;
            this.channel = undefined;
            this.connectPromise = undefined;
        });

        this.connection.on('error', (error) => {
            console.error(`${this.serviceName}: Connection error`, error);
        });
    }

    private attachChannelListeners() {
        if (!this.channel) return;

        this.channel.on('close', () => {
            console.warn(`${this.serviceName}: Channel closed`);
            this.channel = undefined;
        });

        this.channel.on('error', (error) => {
            console.error(`${this.serviceName}: Channel error`, error);
        });
    }

    /**
     * Connect once safely.
     * Parallel calls wait for same promise.
     */
    async connect(
        {
            assertOptions,
            exchangeType = 'topic',
            exchangeAssertOptions = { durable: true },
            prefetch = 1,
        }: ConnectOptions = {}
    ): Promise<void> {
        if (this.connection && this.channel) return;

        if (this.connectPromise) {
            await this.connectPromise;
            return;
        }

        this.connectPromise = (async () => {
            this.connection = await amqp.connect(this.config.config);
            this.attachConnectionListeners();

            this.channel = await this.connection.createChannel();
            this.attachChannelListeners();

            await this.channel.prefetch(prefetch);

            for (const queue of this.config.queues || []) {
                await this.channel.assertQueue(queue, assertOptions);
            }

            for (const exchange of this.config.exchanges || []) {
                await this.channel.assertExchange(
                    exchange,
                    exchangeType,
                    exchangeAssertOptions
                );
            }

            console.log(`${this.serviceName}: RabbitMQ connected`);
        })();

        try {
            await this.connectPromise;
        } finally {
            this.connectPromise = undefined;
        }
    }

    /**
     * Publish to queue (command/task pattern)
     */
    async publishMessage<T>(
        queue: string,
        payload: T,
        {
            assertOptions,
            publishOptions = { persistent: true },
        }: PublishQueueOptions = {}
    ): Promise<boolean> {
        try {
            const channel = this.ensureChannel();

            await channel.assertQueue(queue, assertOptions);

            const ok = channel.sendToQueue(
                queue,
                Buffer.from(JSON.stringify(payload)),
                publishOptions
            );

            console.info(`${this.serviceName}: Sent message -> ${queue}`);
            return ok;
        } catch (error) {
            console.error(`${this.serviceName}: Failed queue publish`, error);
            return false;
        }
    }

    /**
     * Publish to exchange (event pattern)
     */
    async publishEvent<T>(
        exchange: string,
        routingKey: string,
        payload: T,
        {
            exchangeType = 'topic',
            exchangeAssertOptions = { durable: true },
            publishOptions = { persistent: true },
        }: PublishEventOptions = {}
    ): Promise<boolean> {
        try {
            const channel = this.ensureChannel();

            await channel.assertExchange(
                exchange,
                exchangeType,
                exchangeAssertOptions
            );

            const ok = channel.publish(
                exchange,
                routingKey,
                Buffer.from(JSON.stringify(payload)),
                publishOptions
            );

            console.info(
                `${this.serviceName}: Published event -> ${exchange}:${routingKey}`
            );

            return ok;
        } catch (error) {
            console.error(`${this.serviceName}: Failed event publish`, error);
            return false;
        }
    }

    private async processMessage<T>(
        msg: ConsumeMessage,
        handler: (data: T) => Promise<void>,
        noAck: boolean,
        requeueOnFail: boolean
    ) {
        const channel = this.ensureChannel();

        let content: T;

        try {
            content = JSON.parse(msg.content.toString()) as T;
        } catch {
            console.error(`${this.serviceName}: Invalid JSON message`);

            if (!noAck) channel.nack(msg, false, false);
            return;
        }

        try {
            await handler(content);

            if (!noAck) channel.ack(msg);
        } catch (error) {
            console.error(`${this.serviceName}: Handler failed`, error);

            if (!noAck) {
                channel.nack(msg, false, requeueOnFail);
            }
        }
    }

    /**
     * Consume queue messages
     */
    async consumeMessage<T>(
        queue: string,
        handler: (data: T) => Promise<void>,
        {
            assertOptions,
            consumeOptions = { noAck: false },
            requeueOnFail = true,
        }: ConsumeOptions = {}
    ): Promise<string | false> {
        try {
            const channel = this.ensureChannel();

            const q = await channel.assertQueue(queue, assertOptions);

            const result = await channel.consume(
                q.queue,
                async (msg) => {
                    if (!msg) return;

                    await this.processMessage(
                        msg,
                        handler,
                        !!consumeOptions.noAck,
                        requeueOnFail
                    );
                },
                consumeOptions
            );

            console.info(`${this.serviceName}: Consuming queue -> ${queue}`);

            return result.consumerTag;
        } catch (error) {
            console.error(`${this.serviceName}: Failed consumer`, error);
            return false;
        }
    }

    /**
     * Consume events from exchange
     */
    async consumeEvent<T>(
        queue: string,
        exchange: string,
        routingKey: string,
        handler: (data: T) => Promise<void>,
        {
            assertOptions,
            consumeOptions = { noAck: false },
            exchangeType = 'topic',
            exchangeAssertOptions = { durable: true },
            requeueOnFail = true,
        }: ConsumeEventOptions = {}
    ): Promise<string | false> {
        try {
            const channel = this.ensureChannel();

            await channel.assertExchange(
                exchange,
                exchangeType,
                exchangeAssertOptions
            );

            const q = await channel.assertQueue(queue, assertOptions);

            await channel.bindQueue(q.queue, exchange, routingKey);

            const result = await channel.consume(
                q.queue,
                async (msg) => {
                    if (!msg) return;

                    await this.processMessage(
                        msg,
                        handler,
                        !!consumeOptions.noAck,
                        requeueOnFail
                    );
                },
                consumeOptions
            );

            console.info(
                `${this.serviceName}: Consuming event -> ${exchange}:${routingKey}`
            );

            return result.consumerTag;
        } catch (error) {
            console.error(`${this.serviceName}: Failed event consumer`, error);
            return false;
        }
    }

    async cancelConsumer(consumerTag: string): Promise<void> {
        try {
            await this.channel?.cancel(consumerTag);
            console.log(`${this.serviceName}: Consumer cancelled`);
        } catch (error) {
            console.error(`${this.serviceName}: Cancel failed`, error);
        }
    }

    async disconnect(): Promise<void> {
        try {
            await this.channel?.close().catch(() => { });
            await this.connection?.close().catch(() => { });

            this.channel = undefined;
            this.connection = undefined;
            this.connectPromise = undefined;

            console.log(`${this.serviceName}: RabbitMQ disconnected`);
        } catch (error) {
            console.error(`${this.serviceName}: Disconnect failed`, error);
            throw error;
        }
    }

    isConnected(): boolean {
        return !!this.connection && !!this.channel;
    }
}

export default RabbitMQ;