using Confluent.Kafka;

var config = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "billing-service",                  // имя consumer group
    AutoOffsetReset = AutoOffsetReset.Earliest    // новая группа читает топик с начала
};

using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("orders");

// Ctrl+C аккуратно останавливает цикл
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

try
{
    while (true)
    {
        // ждёт следующее сообщение; позицию чтения клиент ведёт сам
        var result = consumer.Consume(cts.Token);

        Console.WriteLine(
            $"партиция {result.Partition.Value}, offset {result.Offset.Value}: " +
            $"{result.Message.Key} -> {result.Message.Value}");
    }
}
catch (OperationCanceledException)
{
    // нажали Ctrl+C
}
finally
{
    consumer.Close();   // сохранить offset'ы и сразу выйти из группы
}