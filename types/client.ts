import { ChannelModel, Options } from "amqplib";

type ExchangeType = 'direct' | 'topic' | 'fanout' | 'headers';
export type Connection = ChannelModel

export type RabbitConfig = {
    config: Options.Connect | string;
    serviceName?: string;
    queues?: string[];
    exchanges?: string[];
};

export type ConnectOptions = {
    assertOptions?: Options.AssertQueue;
    exchangeType?: ExchangeType;
    exchangeAssertOptions?: Options.AssertExchange;
    prefetch?: number;
};

export type PublishQueueOptions = {
    assertOptions?: Options.AssertQueue;
    publishOptions?: Options.Publish;
};

export type PublishEventOptions = {
    exchangeType?: ExchangeType;
    exchangeAssertOptions?: Options.AssertExchange;
    publishOptions?: Options.Publish;
};

export type ConsumeOptions = {
    assertOptions?: Options.AssertQueue;
    consumeOptions?: Options.Consume;
    requeueOnFail?: boolean;
};

export type ConsumeEventOptions = {
    assertOptions?: Options.AssertQueue;
    consumeOptions?: Options.Consume;
    exchangeType?: ExchangeType;
    exchangeAssertOptions?: Options.AssertExchange;
    requeueOnFail?: boolean;
}
